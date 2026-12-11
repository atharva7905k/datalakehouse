"""First-capture failure drills and repeatable, read-only reconciliation of the Stage 5 baseline."""
import argparse
import base64
from collections import Counter
from contextlib import closing, contextmanager
from types import SimpleNamespace
import hashlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import re
import sqlite3
import sys
import threading
import time
from unittest.mock import Mock, patch
from uuid import UUID

from botocore.exceptions import ClientError
from kafka import KafkaConsumer
from stage1 import ROOT
from stage2 import kafka

sys.path.insert(0, str(ROOT))
from construction import bronze as b

ENDS = dict(zip(b.PARTS, (42, 6, 9)))


def check_source():
    description = kafka("topics", "--describe", "--topic", r"buildco\.construction\..*")
    cli_ids = dict(re.findall(r"Topic: (\S+)\s+TopicId: (\S+)", description))
    with closing(b.KafkaAdminClient(bootstrap_servers=b.BROKER)) as admin:
        ids = b.identity(admin)
    assert {t:base64.urlsafe_b64encode(UUID(v).bytes).decode().rstrip("=") for t,v in ids.items()} == cli_ids
    print("PASS cluster, full Kafka CLI topic IDs, partition 0 and offsets 0..42/6/9", flush=True)


def group_client():
    return KafkaConsumer(bootstrap_servers=b.BROKER, group_id=b.GROUP, enable_auto_commit=False,
                         allow_auto_create_topics=False, auto_offset_reset="none")


class Unavailable(BaseHTTPRequestHandler):
    def do_PUT(self):
        self.send_response(503)
        self.send_header("Content-Length", "0")
        self.end_headers()

    def log_message(self, *args):
        pass


@contextmanager
def unavailable_endpoint():
    with ThreadingHTTPServer(("127.0.0.1", 0), Unavailable) as server:
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}"
        finally:
            server.shutdown()
            thread.join()


class Interruption(Exception):
    pass


def first_capture(store, db, observer):
    initial = b.inventory(store)
    assert not initial and db.execute("SELECT count(*) FROM cdc_events").fetchone() == (0,)
    assert all(observer.committed(tp) is None for tp in b.PARTS)
    # The real S3 client receives an HTTP 503 on PUT. Other lakehouse users keep their service.
    secret = json.loads((ROOT / ".local-postgres/bronze-writer.json").read_text())
    with unavailable_endpoint() as endpoint, closing(b.s3_client(secret["accessKey"], secret["secretKey"], endpoint)) as down:
        with patch.object(store, "put_object", down.put_object):
            try:
                b.catch_up(store=store)
            except ClientError as exc:
                assert exc.response["ResponseMetadata"]["HTTPStatusCode"] == 503
            else:
                raise AssertionError("Expected temporary storage failure")
    assert not b.inventory(store) and db.execute("SELECT count(*) FROM cdc_events").fetchone() == (0,)
    assert all(observer.committed(tp) is None for tp in b.PARTS)
    print("PASS HTTP 503 on persistence left objects, catalog rows and Kafka commits at zero", flush=True)

    with patch.object(b, "register", side_effect=Interruption):
        try:
            b.catch_up(store=store)
        except Interruption:
            pass
    orphan, = b.inventory(store)
    assert db.execute("SELECT count(*) FROM cdc_events").fetchone() == (0,)
    assert all(observer.committed(tp) is None for tp in b.PARTS)
    before = store.head_object(Bucket=b.BRONZE_BUCKET, Key=orphan)
    register = b.register

    def interrupt_after_registration(conn, identity, entry):
        register(conn, identity, entry)
        if entry[1] == orphan:
            raise Interruption

    with patch.object(b, "register", interrupt_after_registration):
        try:
            b.catch_up(store=store)
        except Interruption:
            pass
        else:
            raise AssertionError("Catalog interruption did not occur")
    tp = next(tp for tp in b.PARTS if b.object_key(*tp, 0) == orphan)
    assert observer.committed(tp) is None
    assert db.execute("SELECT count(*) FROM cdc_events WHERE object_key=?", (orphan,)).fetchone() == (1,)
    after = store.head_object(Bucket=b.BRONZE_BUCKET, Key=orphan)
    assert (before["LastModified"], before["ETag"]) == (after["LastModified"], after["ETag"])
    print(f"PASS both crash windows at {orphan}; orphan reused, registered record still uncommitted", flush=True)
    partial = b.catch_up(store=store, limit=1)
    assert partial["processed"] == 1 and not partial["complete"]
    assert b.catch_up(store=store)["complete"]
    assert b.catch_up(store=store)["processed"] == 0
    assert b.catch_up(store=store, replay=True)["processed"] == sum(ENDS.values())
    print("PASS bounded stop, recovery, clean restart and full replay", flush=True)


def reconcile(store, db, observer):
    catalog = {row[0]: row[1:] for row in db.execute(
        "SELECT object_key,topic,partition_id,kafka_offset,bucket,sha256,size_bytes FROM cdc_events")}
    keys = b.inventory(store)
    assert keys == set(catalog) and len(keys) == 57
    operations = Counter()
    ids = {name: tid for name, tid in db.execute("SELECT topic,topic_id FROM cdc_sources")}
    reader = KafkaConsumer(bootstrap_servers=b.BROKER, group_id=None, enable_auto_commit=False,
                           auto_offset_reset="none", allow_auto_create_topics=False)
    with closing(reader):
        for tp, end in ENDS.items():
            assert observer.committed(tp) == end
            reader.assign([tp])
            reader.seek(tp, 0)
            expected = 0
            deadline = time.monotonic() + 30
            while expected < end and time.monotonic() < deadline:
                for msg in reader.poll(timeout_ms=1000).get(tp, []):
                    assert msg.offset == expected
                    key = b.object_key(*tp, expected)
                    data = b.read_object(store, key)
                    row = json.loads(data)
                    assert (row["cluster_id"], row["topic_id"], row["topic"], row["partition"], row["offset"]) == (
                        b.CLUSTER, ids[tp.topic], *tp, expected)
                    assert (row["timestamp_ms"], row["timestamp_type"], row["leader_epoch"]) == (
                        msg.timestamp, msg.timestamp_type, msg.leader_epoch)
                    for field, raw in (("key_b64", msg.key), ("value_b64", msg.value)):
                        decoded = None if row[field] is None else base64.b64decode(row[field], validate=True)
                        assert decoded == raw
                    headers = [(n, None if v is None else base64.b64decode(v, validate=True)) for n,v in row["headers"]]
                    assert headers == msg.headers
                    assert catalog[key] == (*tp, expected, b.BRONZE_BUCKET, hashlib.sha256(data).hexdigest(), len(data))
                    operations[json.loads(msg.value)["payload"]["op"] if msg.value is not None else "tombstone"] += 1
                    expected += 1
            assert expected == end
    assert operations == {"r":24, "c":14, "u":7, "d":6, "tombstone":6}
    print("PASS independent Kafka reread, byte fidelity and three-way reconciliation:", dict(operations))


def safety_checks():
    """Exercise mismatch branches in memory without changing the accepted baseline."""
    tp = b.PARTS[0]
    ids = {p.topic: str(UUID(int=i)) for i, p in enumerate(b.PARTS, 1)}
    msg = SimpleNamespace(topic=tp.topic, partition=0, offset=0, timestamp=123, timestamp_type=0,
                          leader_epoch=3, key=b"\x00", value=None,
                          headers=[("repeat", b""), ("repeat", b"\xff"), ("nullable", None)])
    key = b.object_key(*tp, 0)
    data = b.encode(msg, ids[tp.topic])
    assert json.loads(data)["headers"] == [["repeat", ""], ["repeat", "/w=="], ["nullable", None]]

    def rejects(call, expected):
        try:
            call()
        except b.IntegrityError as error:
            assert expected in str(error), error
        else:
            raise AssertionError("Expected rejection: " + expected)

    client = Mock()
    offsets = dict.fromkeys(b.PARTS, 0)
    client.beginning_offsets.return_value = offsets
    client.end_offsets.return_value = {**offsets, tp: 1}
    client.committed.side_effect = lambda p, **kw: client.end_offsets.return_value[p]
    with closing(sqlite3.connect(":memory:")) as db:
        b.initialize(db)
        db.executemany("INSERT INTO cdc_sources VALUES(?,?,?,?)", [
            (p.topic, b.CLUSTER, ids[p.topic], client.end_offsets.return_value[p]) for p in b.PARTS])
        b.register(db, (*tp, 0), (b.BRONZE_BUCKET, key, hashlib.sha256(data).hexdigest(), len(data)))
        def inspect(**replacements):
            b.preflight(db, None, client, {**ids, **replacements}, False)
        with patch.object(b, "inventory", return_value=set()):
            rejects(inspect, "Missing or inconsistent")
        with patch.object(b, "inventory", side_effect=lambda _: {key}), patch.object(b, "read_object", return_value=data):
            rejects(lambda: inspect(**{tp.topic: str(UUID(int=4))}), "identity changed")
            with patch.object(client, "committed", return_value=2):
                rejects(inspect, "Inconsistent Kafka/catalog bounds")
            with patch.object(b, "read_object", return_value=b"corrupt"):
                rejects(inspect, "digest mismatch")
        store = Mock()
        store.put_object.side_effect = ClientError({"Error":{"Code":"PreconditionFailed"},
                                                    "ResponseMetadata":{"HTTPStatusCode":412}}, "PutObject")
        msg.offset = 1
        with patch.object(b, "read_object", return_value=b"conflicting orphan"):
            rejects(lambda: b.persist(db, store, msg, ids[tp.topic]), "conflicts with Kafka")
        assert db.execute("SELECT count(*) FROM cdc_events").fetchone() == (1,)
    print("PASS missing record, changed UUID, offset inconsistency, conflicting objects and binary/duplicate headers")


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--first-capture", action="store_true", help="requires untouched Stage 5 group and Bronze prefix")
    cli.add_argument("--safety-only", action="store_true", help="exercise integrity guards entirely in memory")
    args = cli.parse_args()
    safety_checks()
    if args.safety_only:
        sys.exit(0)
    catalog = b.get_connection() if args.first_capture else sqlite3.connect(
        (ROOT / "catalog/lakehouse_catalog.db").as_uri() + "?mode=ro", uri=True)
    with closing(b.storage()) as store, closing(catalog) as db, closing(group_client()) as observer:
        if args.first_capture:
            b.initialize(db)
        assert observer.beginning_offsets(b.PARTS) == dict.fromkeys(b.PARTS, 0)
        assert observer.end_offsets(b.PARTS) == ENDS
        check_source()
        if args.first_capture:
            first_capture(store, db, observer)
        reconcile(store, db, observer)
