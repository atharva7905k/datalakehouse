"""Bounded, crash-recoverable ingestion of the three construction CDC streams."""
import argparse
import base64
from contextlib import closing, ExitStack
import hashlib
import json
import signal
import threading
import time
from uuid import UUID

from botocore.exceptions import ClientError
from kafka import KafkaAdminClient, KafkaConsumer, TopicPartition
from kafka.consumer.subscription_state import ConsumerRebalanceListener
from kafka.structs import OffsetAndMetadata

from catalog.init_catalog import get_connection
from catalog.init_cdc import initialize
from configs.storage import BRONZE_BUCKET, PROJECT_ROOT
from ingestion.minio_client import s3_client

BROKER = "127.0.0.1:9092"
CLUSTER = "ScYUEPnqQp6lWwf0UQM-BA"
GROUP = "construction-bronze-v1"
TOPICS = ["buildco.construction." + name for name in ("floors", "projects", "rate_cards")]
PARTS = [TopicPartition(topic, 0) for topic in TOPICS]


class IntegrityError(RuntimeError):
    """Stop without changing the Kafka checkpoint."""


def storage():
    secret = json.loads((PROJECT_ROOT / ".local-postgres/bronze-writer.json").read_text())
    return s3_client(secret["accessKey"], secret["secretKey"])


def identity(admin):
    if admin.describe_cluster()["cluster_id"] != CLUSTER:
        raise IntegrityError("Unexpected Kafka cluster")
    ids = {}
    for t in admin.describe_topics(TOPICS):
        if (t["error_code"] or t["is_internal"] or
                [p["partition_index"] for p in t["partitions"]] != [0] or
                not UUID(t["topic_id"]).int):
            raise IntegrityError(f"Unexpected topic metadata: {t['name']}")
        ids[t["name"]] = t["topic_id"]
    if set(ids) != set(TOPICS):
        raise IntegrityError("Incomplete source topic set")
    return ids


def object_key(topic, part, offset):
    return f"construction/{topic}/{part}/{offset}.json"


def b64(data):
    return None if data is None else base64.b64encode(data).decode("ascii")


def encode(msg, topic_id):
    body = dict(version=1, cluster_id=CLUSTER, topic_id=topic_id, topic=msg.topic,
                partition=msg.partition, offset=msg.offset, timestamp_ms=msg.timestamp,
                timestamp_type=msg.timestamp_type, leader_epoch=msg.leader_epoch,
                key_b64=b64(msg.key), value_b64=b64(msg.value),
                headers=[[name, b64(value)] for name, value in msg.headers])
    return json.dumps(body, sort_keys=True, separators=(",", ":")).encode()


def read_object(store, key):
    with closing(store.get_object(Bucket=BRONZE_BUCKET, Key=key)["Body"]) as stream:
        return stream.read()


def inventory(store):
    pages = store.get_paginator("list_objects_v2").paginate(Bucket=BRONZE_BUCKET, Prefix="construction/")
    return {obj["Key"] for page in pages for obj in page.get("Contents", [])}


def preflight(conn, store, consumer, ids, replay):
    lows = consumer.beginning_offsets(PARTS, timeout_ms=10000)
    ends = consumer.end_offsets(PARTS, timeout_ms=10000)
    stored = {topic: (cluster, tid, end) for topic, cluster, tid, end in
              conn.execute("SELECT topic,cluster_id,topic_id,observed_end FROM cdc_sources")}
    objects = inventory(store)
    if (stored and set(stored) != set(TOPICS)) or (not stored and objects):
        raise IntegrityError("Incomplete source registry or unbound Bronze objects")
    committed = {}
    for tp in PARTS:
        low, end = lows[tp], ends[tp]
        if stored:
            cluster, tid, previous_end = stored[tp.topic]
            if (cluster, tid) != (CLUSTER, ids[tp.topic]) or end < previous_end:
                raise IntegrityError(f"Source identity changed or end offset regressed: {tp.topic}")
        saved = consumer.committed(tp, timeout_ms=10000)
        committed[tp] = 0 if saved is None else saved
        rows = conn.execute("""SELECT kafka_offset,bucket,object_key,sha256,size_bytes FROM cdc_events
                               WHERE topic=? AND partition_id=0 ORDER BY kafka_offset""", (tp.topic,))
        count = 0
        for off, bucket, key, digest, size in rows:
            if off != count or bucket != BRONZE_BUCKET or key != object_key(*tp, off) or key not in objects:
                raise IntegrityError(f"Missing or inconsistent registered record: {tp.topic}/{count}")
            body = read_object(store, key)
            if len(body) != size or hashlib.sha256(body).hexdigest() != digest:
                raise IntegrityError(f"Object/catalog digest mismatch: {key}")
            objects.remove(key)
            count += 1
        if not low <= committed[tp] <= count <= end or count - committed[tp] > 1:
            raise IntegrityError(f"Inconsistent Kafka/catalog bounds: {tp}, {low}/{saved}/{count}/{end}")
        if replay and low != 0:
            raise IntegrityError(f"Full replay requires offset zero: {tp.topic}")
        # Exactly the next unregistered object can survive a crash after PUT.
        if count < end:
            objects.discard(object_key(*tp, count))
    if objects:
        raise IntegrityError("Unexpected objects beyond the contiguous Bronze prefix")
    with conn:
        for tp in PARTS:
            conn.execute("""INSERT INTO cdc_sources VALUES(?,?,?,?)
                ON CONFLICT(topic) DO UPDATE SET observed_end=max(observed_end,excluded.observed_end)
                WHERE cluster_id=excluded.cluster_id AND topic_id=excluded.topic_id""",
                         (tp.topic, CLUSTER, ids[tp.topic], ends[tp]))
    return lows, ends, committed


def persist(conn, store, msg, tid):
    key = object_key(msg.topic, msg.partition, msg.offset)
    data = encode(msg, tid)
    digest = hashlib.sha256(data).hexdigest()
    identity_key = (msg.topic, msg.partition, msg.offset)
    entry = (BRONZE_BUCKET, key, digest, len(data))
    prior = conn.execute("""SELECT bucket,object_key,sha256,size_bytes FROM cdc_events
                            WHERE topic=? AND partition_id=? AND kafka_offset=?""", identity_key).fetchone()
    if prior:
        if prior != entry or read_object(store, key) != data:
            raise IntegrityError(f"Replay conflicts with persisted record: {key}")
        return
    try:
        store.put_object(Bucket=BRONZE_BUCKET, Key=key, Body=data,
                         ContentType="application/json", IfNoneMatch="*")
    except ClientError as error:
        if error.response["ResponseMetadata"]["HTTPStatusCode"] != 412:
            raise
        if read_object(store, key) != data:
            raise IntegrityError(f"Existing object conflicts with Kafka: {key}") from error
    register(conn, identity_key, entry)


def register(conn, identity_key, entry):
    with conn:
        conn.execute("""INSERT INTO cdc_events(topic,partition_id,kafka_offset,bucket,object_key,sha256,size_bytes)
                        VALUES(?,?,?,?,?,?,?)""", (*identity_key, *entry))


class Assignment(ConsumerRebalanceListener):
    """Accept one owner for the full source cut and fence in-flight work on revocation."""
    def __init__(self, consumer, cursor):
        self.consumer = consumer
        self.cursor = cursor
        self.ready = False
        self.generation = 0

    def on_partitions_assigned(self, partitions):
        if not partitions:
            return
        if set(partitions) != set(PARTS):
            raise IntegrityError("Bronze group requires a single consumer owning all three partitions")
        for tp in partitions:
            self.consumer.seek(tp, self.cursor[tp])
        self.ready = True
        self.generation += 1

    def on_partitions_revoked(self, partitions):
        self.ready = False
        self.generation += 1


def catch_up(*, store=None, replay=False, limit=None, timeout=180, stop=None):
    stop = stop or threading.Event()
    deadline = time.monotonic() + timeout
    with ExitStack() as stack:
        conn = stack.enter_context(closing(get_connection()))
        initialize(conn)
        store = store or stack.enter_context(closing(storage()))
        admin = stack.enter_context(closing(KafkaAdminClient(bootstrap_servers=BROKER)))
        consumer = KafkaConsumer(bootstrap_servers=BROKER, group_id=GROUP, enable_auto_commit=False,
                                 auto_offset_reset="none", allow_auto_create_topics=False)
        stack.callback(consumer.close, autocommit=False, timeout_ms=10000)
        ids = identity(admin)
        lows, ends, committed = preflight(conn, store, consumer, ids, replay)
        cursor = (lows if replay else committed).copy()
        assignment = Assignment(consumer, cursor)
        consumer.subscribe(topics=TOPICS, listener=assignment)
        processed = 0
        checked_generation = -1
        while cursor != ends and not stop.is_set() and (limit is None or processed < limit):
            if time.monotonic() >= deadline:
                raise TimeoutError("Catch-up deadline reached; durable prefix is retryable")
            batch = consumer.poll(timeout_ms=500, max_records=1)
            if not assignment.ready and not batch:
                continue
            generation = assignment.generation
            if not assignment.ready or identity(admin) != ids:
                raise IntegrityError("Kafka assignment or source changed during catch-up")
            if generation != checked_generation:
                for tp in PARTS:
                    if (consumer.committed(tp, timeout_ms=10000) or 0) != committed[tp]:
                        raise IntegrityError("Group offset changed between preflight and assignment")
                checked_generation = generation
            for tp, messages in batch.items():
                if cursor[tp] == ends[tp]:
                    consumer.pause(tp)
                    continue
                for msg in messages:
                    if msg.offset != cursor[tp]:
                        raise IntegrityError(f"Expected {tp} offset {cursor[tp]}, got {msg.offset}")
                    persist(conn, store, msg, ids[tp.topic])
                    next_offset = msg.offset + 1
                    if next_offset > committed[tp]:
                        if assignment.generation != generation or identity(admin) != ids:
                            raise IntegrityError("Source changed before offset commit")
                        consumer.commit({tp: OffsetAndMetadata(next_offset, "", msg.leader_epoch)}, timeout_ms=10000)
                        committed[tp] = next_offset
                    cursor[tp] = next_offset
                    processed += 1
        return {"processed": processed, "complete": cursor == ends,
                "committed": {tp.topic: committed[tp] for tp in PARTS}}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--replay", action="store_true", help="verify from zero without lowering group offsets")
    parser.add_argument("--max-records", type=int)
    parser.add_argument("--timeout", type=int, default=180, help="catch-up deadline in seconds")
    args = parser.parse_args()
    if args.timeout <= 0 or (args.max_records is not None and args.max_records <= 0):
        parser.error("Bounds must be positive")
    halt = threading.Event()
    for sig in {signal.SIGINT, signal.SIGTERM, getattr(signal, "SIGBREAK", signal.SIGINT)}:
        signal.signal(sig, lambda *_: halt.set())
    print(json.dumps(catch_up(replay=args.replay, limit=args.max_records, timeout=args.timeout, stop=halt)))
