"""Verify Stage 3 on the quiescent seed while the initial snapshot is retained."""
import json
import time
from datetime import datetime
from decimal import Decimal

from stage1 import CDC, FINGERPRINT, WRITER, query
from stage2 import compose, kafka, rest

NAME = "construction-postgres"
URL = "connectors/" + NAME
PREFIX = "buildco.construction."
KEYS = {"projects": "project_id", "floors": "floor_id", "rate_cards": "rate_id"}
SLOT = "construction_cdc_v1"
EXCLUDED = {"stage2-smoke", "manual-stage2-test"}


def wait(check, description):
    deadline = time.monotonic() + 120
    while time.monotonic() < deadline:
        if result := check():
            return result
        time.sleep(1)
    raise TimeoutError(description)


def positions():
    ends = {}
    for row in kafka("get-offsets", "--time", "latest").splitlines():
        topic, partition, end = row.rsplit(":", 2)
        if topic.startswith(PREFIX):
            assert topic[len(PREFIX):] in KEYS and partition == "0", row
        ends[topic, int(partition)] = int(end)
    return ends


def records(table, start, end):
    if start == end:
        return []
    raw = kafka("console-consumer", "--topic", PREFIX + table, "--partition", "0",
                "--offset", str(start), "--max-messages", str(end - start),
                "--timeout-ms", "12000", "--property", "print.offset=true", "--property", "print.key=true")
    result = []
    for i, line in enumerate(raw.splitlines(), start):
        offset, key, value = line.split("\t")
        assert offset == f"Offset:{i}"
        key = json.loads(key)["payload"]
        assert set(key) == {KEYS[table]}
        event = json.loads(value)
        if event is not None:
            event = event["payload"]
            source = event["source"]
            assert (source["name"], source["db"], source["schema"], source["table"]) == (
                "buildco", "construction", "construction", table)
            assert source["connector"] == "postgresql" and source["version"] == "3.3.2.Final"
            assert source["lsn"] > 0 and source["ts_ms"] > 0 and event["ts_ms"] > 0
            if event["op"] != "r":
                assert source["snapshot"] == "false" and source["txId"] > 0
        result.append((key[KEYS[table]], event))
    assert len(result) == end - start
    return result


def normalized(row):
    result = row.copy()
    for field, value in row.items():
        if value is None:
            continue
        if field.endswith("_at") or field == "effective_from":
            result[field] = datetime.fromisoformat(value.replace("Z", "+00:00"))
        if field in ("area_sqft", "inr_per_sqft", "booked_inr"):
            result[field] = Decimal(str(value))
    return result


def snapshots(ends):
    for table, pk in KEYS.items():
        source_rows = query(CDC, f"SELECT to_jsonb(t) FROM construction.{table} t")
        expected = [json.loads(line, parse_float=Decimal) for line in source_rows.splitlines()]
        captured = []
        for key, event in records(table, 0, ends[PREFIX + table, 0]):
            if event and event["op"] == "r":
                assert event["before"] is None and event["source"]["snapshot"] != "false"
                assert event["after"][pk] == key
                captured.append(normalized(event["after"]))
        assert sorted(captured, key=lambda r: r[pk]) == sorted(map(normalized, expected), key=lambda r: r[pk])
        print(f"PASS {table}: {len(captured)} snapshot keys and full rows match PostgreSQL", flush=True)


def control(action):
    compose("exec", "-T", "connect", "curl", "-fsS", "--max-time", "30", "-o", "/dev/null",
            "-X", "PUT", f"http://connect:8083/{URL}/{action}")


def running():
    status = rest(URL + "/status")
    return status["connector"]["state"] == "RUNNING" and [t["state"] for t in status["tasks"]] == ["RUNNING"]


def floor_insert():
    return int(query(WRITER, """INSERT INTO construction.floors(project_id, floor_number, area_sqft)
        SELECT p.project_id, coalesce(max(f.floor_number),0)+1, 123.45 FROM construction.projects p
        LEFT JOIN construction.floors f USING(project_id)
        WHERE p.project_name='Demo Terraces' AND p.city='Pune' GROUP BY p.project_id RETURNING floor_id"""))


def verify_changes(ends):
    topic = (PREFIX + "floors", 0)
    start = ends[topic]
    floor = floor_insert()
    print(f"Committed disposable floor_id={floor}", flush=True)
    target = f"construction.floors WHERE floor_id={floor}"
    stopped = False
    try:
        rolled = int(query(WRITER, f"""BEGIN;
            INSERT INTO construction.floors(project_id,floor_number,area_sqft)
            SELECT project_id,floor_number+1,987.65 FROM {target} RETURNING floor_id;
            UPDATE construction.floors SET area_sqft=987.65 WHERE floor_id={floor}; ROLLBACK;"""))
        query(WRITER, f"""UPDATE construction.floors SET status='under_construction',
            construction_started_at=current_timestamp WHERE floor_id={floor} RETURNING floor_id""")
        wait(lambda: positions()[topic] >= start + 2, "insert/update did not arrive")
        first, second = records("floors", start, start + 2)
        assert first[0] == second[0] == floor and first[1]["op"] == "c" and second[1]["op"] == "u"
        initial = first[1]["after"]
        updated = second[1]["after"]
        assert first[1]["before"] is None and initial["status"] == "planned" and initial["floor_id"] == floor
        assert second[1]["before"] == initial and updated["status"] == "under_construction"
        assert updated["construction_started_at"] and updated["area_sqft"] == initial["area_sqft"] == "123.45"
        assert updated["floor_id"] == floor
        control("stop")
        stopped = True
        wait(lambda: rest(URL + "/status")["connector"]["state"] == "STOPPED", "connector stop")
        wait(lambda: query("postgres", f"SELECT NOT active FROM pg_replication_slots WHERE slot_name='{SLOT}'") == "t",
             "slot was not released")
        checkpoint, = rest(URL + "/offsets")["offsets"]
        assert checkpoint["partition"]["server"] == "buildco"
        saved = checkpoint["offset"]["lsn"]
        assert saved >= second[1]["source"]["lsn"], "Update wasn't durably checkpointed"
        assert positions()[topic] == start + 2
        assert int(query(WRITER, f"DELETE FROM {target} RETURNING floor_id")) == floor
        control("resume")
        wait(running, "connector resume")
        stopped = False
        wait(lambda: positions()[topic] >= start + 4, "offline delete did not arrive")
        final = positions()
        for name in KEYS:
            pair = (PREFIX + name, 0)
            assert final[pair] == ends[pair] + (4 if pair == topic else 0)
        assert {k:v for k,v in final.items() if k[0] in EXCLUDED} == {k:v for k,v in ends.items() if k[0] in EXCLUDED}
        delete, tombstone = records("floors", start + 2, start + 4)
        assert delete[0] == floor and delete[1]["op"] == "d"
        assert delete[1]["before"] == updated and delete[1]["after"] is None
        assert tombstone == (floor, None)
        delete_lsn = delete[1]["source"]["lsn"]
        assert delete_lsn > saved
        wait(lambda: rest(URL + "/offsets")["offsets"][0]["offset"]["lsn"] >= delete_lsn,
             "post-restart delete offset did not flush")
        print(f"PASS partition 0 offsets {start}..{start+3}: c/u/d/null for floor {floor}; rollback ID {rolled} absent")
        print(f"PASS restart: saved LSN {saved}, offline delete LSN {delete_lsn}; no additional snapshot rows")
    finally:
        if stopped:
            control("resume")
            wait(running, "resume after failed test")
        # Only this run's generated, cancellable fixture is eligible for cleanup.
        if query(CDC, f"SELECT EXISTS(SELECT FROM {target})") == "t":
            query(WRITER, f"DELETE FROM {target} AND status IN ('planned','under_construction')")


if __name__ == "__main__":
    wait(running, "connector/task readiness")
    fingerprint = query(CDC, FINGERPRINT)
    ends = positions()
    snapshots(ends)
    verify_changes(ends)
    assert fingerprint == query(CDC, FINGERPRINT)
    slot = query("postgres", f"""SELECT s.plugin, s.active, s.wal_status, r.usename,
        pg_wal_lsn_diff(pg_current_wal_lsn(),s.restart_lsn), s.safe_wal_size, s.confirmed_flush_lsn
        FROM pg_replication_slots s JOIN pg_stat_replication r ON r.pid=s.active_pid
        WHERE s.slot_name='{SLOT}' AND s.database='construction' AND s.invalidation_reason IS NULL""")
    plugin, active, status, role, retained, safe, confirmed = slot.split("|")
    assert (plugin, active, role) == ("pgoutput", "t", CDC)
    assert status in ("reserved", "extended") and int(safe) > 0 and confirmed
    print(f"PASS seed fingerprints; slot {status}, confirmed {confirmed}, retained {retained} B, headroom {safe} B")
