"""Acceptance on the quiescent 57-record construction cut. Uses only Silver test writes."""
from collections import Counter
from contextlib import closing
from datetime import timezone
from decimal import Decimal
import json
import sqlite3
import sys
from unittest.mock import patch
from zoneinfo import ZoneInfo

import pyarrow as pa
import pyarrow.parquet as pq
from stage1 import ROOT

sys.path.insert(0, str(ROOT))
from construction import silver as s
from construction.silver_rows import FIELDS, PK, history_schema, instant
from configs.storage import CATALOG_DB_PATH, SILVER_BUCKET


def latest():
    with closing(sqlite3.connect(CATALOG_DB_PATH.as_uri() + "?mode=ro", uri=True)) as db:
        return json.loads(db.execute("SELECT manifest_json FROM cdc_runs ORDER BY reporting_at DESC,run_id DESC LIMIT 1"
                                     ).fetchone()[0])


def reconcile(manifest):
    histories, current = {}, {}
    with closing(s.storage()) as store, closing(s.source()) as pg:
        for table in FIELDS:
            for name in (table, table+"_history"):
                output = manifest["outputs"][name]
                with closing(store.get_object(Bucket=SILVER_BUCKET, Key=output["key"])["Body"]) as body:
                    raw = body.read()
                assert s.digest(raw) == output["sha256"] and len(raw) == output["size_bytes"]
                arr = pq.read_table(pa.BufferReader(raw))
                expected = pa.schema(FIELDS[table]) if name == table else history_schema(table)
                assert arr.schema.equals(expected), (name, arr.schema, expected)
                assert len(arr) == output["rows"]
                if name == table:
                    rows = arr.to_pylist()
                    source = pg.execute(f"SELECT {','.join(FIELDS[table])} FROM construction.{table} "
                                        f"ORDER BY {PK[table]}").fetchall()
                    assert [tuple(r.values()) for r in rows] == source
                    current[table] = rows
                else:
                    histories[table] = arr.to_pylist()
    assert {k:len(v) for k,v in current.items()} == {"projects":6,"floors":17,"rate_cards":9}
    assert {k:len(v) for k,v in histories.items()} == {"projects":6,"floors":42,"rate_cards":9}
    counts = Counter(r["op"] for rows in histories.values() for r in rows)
    assert counts == {"r":24,"c":14,"u":7,"d":6,"tombstone":6}
    for rows in histories.values():
        assert [r["kafka_offset"] for r in rows] == list(range(len(rows)))
    floors = current["floors"]
    assert Counter(f["status"] for f in floors) == {"planned":3,"under_construction":3,"completed":3,"sold":8}
    assert sum(f["booked_inr"] for f in floors if f["status"]=="sold") == Decimal("71187965.25")
    ids = {f["floor_id"] for f in floors}
    for op in ("d","tombstone"):
        cancelled = {h["entity_id"] for h in histories["floors"] if h["op"]==op}
        assert cancelled == {24,26,28,30,32,33} and ids.isdisjoint(cancelled)
    midnight_sales = [f["sold_at"] for f in floors if f["sold_at"] and
                      f["sold_at"].astimezone(ZoneInfo("Asia/Kolkata")).isoformat()=="2024-07-01T00:00:00+05:30"]
    assert midnight_sales and all(t.astimezone(timezone.utc).isoformat()=="2024-06-30T18:30:00+00:00" for t in midnight_sales)
    print("PASS persisted schemas, every current PostgreSQL field, 57 offsets, status counts, exact INR, IST and cancellations")


def failures_and_retry():
    previous = latest()
    reconcile(previous)
    same = s.build(instant(previous["reporting_at"]))
    assert same == previous
    print("PASS repeat run returned the identical manifest and six file hashes")
    with closing(s.source()) as pg:
        next_time = pg.execute("SELECT clock_timestamp()").fetchone()[0]
    connect = s.get_connection

    def hide_input():
        db = connect()
        db.execute("""CREATE TEMP VIEW cdc_events AS SELECT * FROM main.cdc_events
            WHERE NOT(topic='buildco.construction.floors' AND kafka_offset=0)""")
        return db

    with patch.object(s, "get_connection", hide_input):
        try:
            s.build(next_time)
        except ValueError as exc:
            assert "Missing inventory" in str(exc)
        else:
            raise AssertionError("Incomplete cut accepted")
    assert latest() == previous
    print("PASS missing catalog input rejected before publication")

    def refuse_manifest():
        db = connect()
        db.execute("""CREATE TEMP TRIGGER test_publication BEFORE INSERT ON main.cdc_runs
                      BEGIN SELECT RAISE(ABORT,'test manifest failure'); END""")
        return db

    written = []
    put = s.put_verified
    def track(store, key, data):
        put(store, key, data)
        written.append((key,s.digest(data)))

    with patch.object(s, "get_connection", refuse_manifest), patch.object(s, "put_verified", track):
        try:
            s.build(next_time)
        except sqlite3.IntegrityError as exc:
            assert "test manifest failure" in str(exc)
        else:
            raise AssertionError("Expected publication failure")
    assert len(written)==6 and latest()==previous
    recovered = s.build(next_time)
    assert latest()==recovered and recovered["run_id"]!=previous["run_id"]
    assert set(written)=={(v["key"],v["sha256"]) for v in recovered["outputs"].values()}
    reconcile(recovered)
    print("PASS failed manifest transaction preserved previous publication; retry reused six immutable files")
    print("Published run", recovered["run_id"], "at", recovered["reporting_at"])
    print("Parquet bytes",sum(o["size_bytes"] for o in recovered["outputs"].values()))


if __name__ == "__main__":
    failures_and_retry()
