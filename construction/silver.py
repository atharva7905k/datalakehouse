"""Rebuild a validated, immutable Silver run from a quiescent construction cut."""
import argparse
from contextlib import closing, ExitStack
from datetime import timezone
import hashlib
import json
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
import time

from botocore.exceptions import ClientError
import duckdb
from kafka import KafkaAdminClient, KafkaConsumer
import psycopg
import pyarrow as pa
import pyarrow.parquet as pq

from catalog.init_catalog import get_connection
from configs.storage import BRONZE_BUCKET, PROJECT_ROOT, SILVER_BUCKET
from construction import bronze as b
from construction.silver_rows import FIELDS, PK, decode, history_schema, instant, require
from ingestion.minio_client import s3_client

VERSION = 1
SQL = Path(__file__).parent / "sql/silver/validate.sql"
SECRETS = PROJECT_ROOT / ".local-postgres"


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"))


def digest(data):
    return hashlib.sha256(data).hexdigest()


def storage():
    creds = json.loads((SECRETS / "silver-writer.json").read_text())
    return s3_client(creds["accessKey"], creds["secretKey"])


def source():
    return psycopg.connect(host="127.0.0.1", dbname="construction", user="construction_cdc",
                           password=(SECRETS / "construction_cdc").read_text().strip(),
                           options="-c default_transaction_read_only=on -c timezone=UTC -c statement_timeout=10000",
                           application_name="construction-silver", autocommit=True, connect_timeout=5)


def connect_info(path):
    result = subprocess.run(["docker", "compose", "-f", str(PROJECT_ROOT / "docker/docker-compose.yml"),
                             "exec", "-T", "connect", "curl", "-fsS", "--max-time", "8",
                             "http://connect:8083/connectors/construction-postgres/" + path],
                            capture_output=True, timeout=15, check=True)
    return json.loads(result.stdout)


def source_token(pg):
    token, busy = pg.execute("""SELECT pg_current_snapshot()::text,
        EXISTS(SELECT FROM pg_stat_activity WHERE datname=current_database() AND usename='construction_writer')
        OR EXISTS(SELECT FROM pg_locks WHERE relation IN ('construction.projects'::regclass,
            'construction.floors'::regclass,'construction.rate_cards'::regclass)
            AND mode IN ('RowExclusiveLock','AccessExclusiveLock'))""").fetchone()
    require(not busy, "Pause construction writes before establishing the cut")
    return token


def wait_for_replication(pg):
    fence, now = pg.execute("SELECT pg_current_wal_flush_lsn()::text, clock_timestamp()").fetchone()
    # PostgreSQL hides replication feedback columns from the CDC role. Query just
    # this boolean via the existing local owner/peer route without expanding grants.
    sql = """SELECT EXISTS(SELECT FROM pg_replication_slots s JOIN pg_stat_replication r
        ON r.pid=s.active_pid WHERE s.slot_name='construction_cdc_v1' AND s.plugin='pgoutput'
        AND s.database=current_database() AND s.invalidation_reason IS NULL
        AND r.usename='construction_cdc' AND r.write_lsn >= :'fence'::pg_lsn);"""
    deadline = time.monotonic() + 25
    while time.monotonic() < deadline:
        result = subprocess.run(["docker","compose","-f",str(PROJECT_ROOT / "docker/docker-compose.yml"),
                                 "exec","-T","--user","postgres","postgres","psql","-XqAtw","-d","construction",
                                 "-v","ON_ERROR_STOP=1","-v",f"fence={fence}"],
                                input=sql, text=True, capture_output=True, check=True, timeout=10)
        if result.stdout.strip() == "t":
            return now
        time.sleep(.5)
    raise RuntimeError("Active CDC slot has not received through the source WAL fence")


def boundaries(admin, observer, db):
    status = connect_info("status")
    require(status["connector"]["state"] == "RUNNING" and [t["state"] for t in status["tasks"]] == ["RUNNING"],
            "Connector/task is not running")
    offsets = connect_info("offsets")["offsets"]
    require(len(offsets) == 1 and offsets[0]["partition"] == {"server":"buildco"}, "Unknown connector checkpoint")
    require(admin.describe_groups([b.GROUP])[b.GROUP]["group_state"] == "Empty", "Stop Bronze before Silver")
    ids = b.identity(admin)
    ends = observer.end_offsets(b.PARTS, timeout_ms=10000)
    registered = dict((t,(c,i,end)) for t,c,i,end in db.execute("SELECT * FROM cdc_sources"))
    require(set(registered) == set(b.TOPICS), "Unexpected Bronze source inventory")
    for tp in b.PARTS:
        require(registered.get(tp.topic) == (b.CLUSTER, ids[tp.topic], ends[tp])
                and (observer.committed(tp, timeout_ms=10000) or 0) == ends[tp], f"Incomplete cut for {tp.topic}")
    return ids, ends, offsets[0]["offset"]["lsn"]


def load_cut(store, db, reader, ids, ends, checkpoint):
    histories, inventory = {}, []
    keys = b.inventory(store)
    lows = reader.beginning_offsets(b.PARTS, timeout_ms=10000)
    for tp in b.PARTS:
        table = tp.topic.rsplit(".", 1)[1]
        end, low = ends[tp], lows[tp]
        entries = db.execute("""SELECT kafka_offset,bucket,object_key,sha256,size_bytes FROM cdc_events
            WHERE topic=? AND partition_id=0 ORDER BY kafka_offset""", (tp.topic,)).fetchall()
        require(len(entries) == end, f"Missing inventory for {table}")
        history = []
        for n, (off,bucket,key,sha,size) in enumerate(entries):
            require(off == n and key == b.object_key(*tp, n) and bucket == BRONZE_BUCKET and key in keys,
                    f"Invalid inventory position {tp.topic}/{n}")
            raw = b.read_object(store, key)
            require(len(raw) == size and digest(raw) == sha, f"Bronze integrity failure: {key}")
            history.append(decode(raw, tp.topic, n, key, sha, b.CLUSTER, ids[tp.topic]))
            inventory.append([key, sha])
            keys.remove(key)
        # Bind retained Kafka bytes to the same inventory hashes without joining the Bronze group.
        reader.assign([tp])
        reader.seek(tp, low)
        cursor = low
        deadline = time.monotonic() + 30
        while cursor < end:
            require(time.monotonic() < deadline, "Kafka read timed out")
            for msg in reader.poll(timeout_ms=500, max_records=end-cursor).get(tp, []):
                require(msg.offset == cursor and digest(b.encode(msg, ids[tp.topic])) == entries[cursor][3],
                        f"Kafka/Bronze mismatch at {tp}/{cursor}")
                cursor += 1
        histories[table] = history
    require(not keys, "Unregistered construction objects in Bronze")
    events = [r for h in histories.values() for r in h if r["op"] != "tombstone"]
    require(any(r["snapshot"] in ("last","first_last") for r in events), "Incomplete initial snapshot")
    require(max(r["source_lsn"] for r in events) == checkpoint, "Bronze does not reach connector checkpoint")
    return histories, digest(canonical(inventory).encode())


def transform(con, histories, pg, at):
    con.execute("SET TimeZone='UTC'")
    con.execute("SET threads=1")
    for table, history in histories.items():
        name = table + "_history"
        con.register(name, pa.Table.from_pylist(history, schema=history_schema(table)))
        broken = con.execute(f"""WITH chain AS (
            SELECT *, lag(op) OVER w AS prior_op, lag(after_image) OVER w AS prior_image,
                   lead(op) OVER w AS next_op FROM {name}
            WINDOW w AS (PARTITION BY entity_id ORDER BY kafka_offset))
            SELECT kafka_offset FROM chain WHERE
                (op IN ('r','c') AND prior_op IS NOT NULL)
                OR (op IN ('u','d') AND (prior_image IS NULL OR prior_image IS DISTINCT FROM before_image))
                OR (op='d' AND next_op IS DISTINCT FROM 'tombstone')
                OR (op='tombstone' AND prior_op IS DISTINCT FROM 'd')
                OR coalesce(capture_time,kafka_time) > ? LIMIT 1""", [at]).fetchone()
        require(broken is None, f"Invalid {table} history or reporting instant at offset {broken}")
        con.execute(f"""CREATE TEMP VIEW {table} AS SELECT after_image.* FROM (
            SELECT after_image, op FROM {name} WHERE op <> 'tombstone'
            QUALIFY row_number() OVER (PARTITION BY entity_id ORDER BY kafka_offset DESC)=1)
            WHERE op <> 'd'""")
        cols = ",".join(FIELDS[table])
        source_rows = pg.execute(f"SELECT {cols} FROM construction.{table} ORDER BY {PK[table]}").fetchall()
        current = con.execute(f"SELECT {cols} FROM {table} ORDER BY {PK[table]}").to_arrow_table()
        require([tuple(r.values()) for r in current.to_pylist()] == source_rows,
                f"Full row comparison failed for {table}")
    violations = con.execute(SQL.read_text()).fetchone()
    require(not violations, f"Business constraint failed: {violations}")


def put_verified(store, key, data):
    try:
        store.put_object(Bucket=SILVER_BUCKET, Key=key, Body=data, IfNoneMatch="*",
                         ContentType="application/vnd.apache.parquet")
    except ClientError as exc:
        if exc.response["ResponseMetadata"]["HTTPStatusCode"] != 412:
            raise
    with closing(store.get_object(Bucket=SILVER_BUCKET, Key=key)["Body"]) as stream:
        require(stream.read() == data, f"Immutable Silver object conflict: {key}")


def write_outputs(con, store, run_id):
    outputs = {}
    with TemporaryDirectory() as directory:
        for table, pk in PK.items():
            for name, order in ((table,pk), (table+"_history","kafka_offset")):
                path = Path(directory) / (name + ".parquet")
                con.execute(f"COPY (SELECT * FROM {name} ORDER BY {order}) TO ? (FORMAT PARQUET, COMPRESSION ZSTD)",
                            [str(path)])
                # Read the file back and compare both directions, including duplicates, before upload.
                delta = con.execute(f"""SELECT count(*) FROM (
                    (SELECT * FROM {name} EXCEPT ALL SELECT * FROM read_parquet(?))
                    UNION ALL (SELECT * FROM read_parquet(?) EXCEPT ALL SELECT * FROM {name}))""",
                    [str(path), str(path)]).fetchone()[0]
                require(delta == 0, f"Parquet round trip failed for {name}")
                data = path.read_bytes()
                key = f"construction/runs/{run_id}/{name}.parquet"
                put_verified(store, key, data)
                outputs[name] = dict(bucket=SILVER_BUCKET, key=key, sha256=digest(data),
                                     size_bytes=len(data), rows=pq.read_metadata(path).num_rows)
    return outputs


def publish(db, manifest):
    encoded = canonical(manifest)
    with db:
        db.execute("BEGIN IMMEDIATE")
        db.execute("""CREATE TABLE IF NOT EXISTS cdc_runs(
            run_id TEXT PRIMARY KEY, reporting_at TEXT NOT NULL, manifest_json TEXT NOT NULL)""")
        db.execute("INSERT INTO cdc_runs(run_id,reporting_at,manifest_json) VALUES(?,?,?) ON CONFLICT(run_id) DO NOTHING",
                   (manifest["run_id"], manifest["reporting_at"], encoded))
        require(db.execute("SELECT manifest_json FROM cdc_runs WHERE run_id=?",(manifest["run_id"],)
                           ).fetchone() == (encoded,), "Published manifest conflict")


def build(report_at=None):
    with ExitStack() as stack:
        def opened(resource):
            return stack.enter_context(closing(resource))
        pg = opened(source())
        token = source_token(pg)
        now = wait_for_replication(pg)
        at = report_at or now
        require(at.utcoffset() is not None and at <= now, "Invalid reporting instant")
        db = opened(get_connection())
        store = opened(storage())
        admin = opened(KafkaAdminClient(bootstrap_servers=b.BROKER))
        observer = opened(KafkaConsumer(bootstrap_servers=b.BROKER, group_id=b.GROUP, enable_auto_commit=False))
        reader = opened(KafkaConsumer(bootstrap_servers=b.BROKER, group_id=None, enable_auto_commit=False,
                                      allow_auto_create_topics=False, auto_offset_reset="none"))
        ids, ends, checkpoint = boundaries(admin, observer, db)
        histories, inventory_hash = load_cut(store, db, reader, ids, ends, checkpoint)
        inputs = {tp.topic: dict(topic_id=ids[tp.topic], partition=0, start=0, end=ends[tp]) for tp in b.PARTS}
        manifest = dict(transform_version=VERSION, reporting_at=at.astimezone(timezone.utc).isoformat(timespec="microseconds"),
                        cluster_id=b.CLUSTER, input_bucket=BRONZE_BUCKET, inputs=inputs,
                        inventory_sha256=inventory_hash, source_lsn=checkpoint)
        run_id = digest(canonical(manifest).encode())
        con = opened(duckdb.connect())
        transform(con, histories, pg, at)
        manifest.update(run_id=run_id, outputs=write_outputs(con, store, run_id))
        require(boundaries(admin, observer, db) == (ids,ends,checkpoint) and source_token(pg) == token,
                "Source changed during Silver refresh")
        publish(db, manifest)
        return manifest


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--report-at", type=instant, help="repeat an explicit UTC-offset reporting instant")
    print(canonical(build(parser.parse_args().report_at)))
