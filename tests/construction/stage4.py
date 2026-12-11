"""Exercise two synthetic city runs and reconcile every commit with PostgreSQL and Kafka."""
import argparse
from collections import defaultdict
from datetime import timedelta
from decimal import Decimal
import json
import signal
import subprocess
import sys
import time
from unittest.mock import patch

from stage1 import CDC, ROOT, query
from stage3 import KEYS, PREFIX, normalized, positions, records, running, wait

sys.path.insert(0, str(ROOT))
from construction import simulate

CLI = [sys.executable, "-B", str(ROOT / "construction/simulate.py")]


def source():
    tables = {}
    for table, pk in KEYS.items():
        lines = query(CDC, f"SELECT to_jsonb(t) FROM construction.{table} t")
        rows = [json.loads(line, parse_float=Decimal) for line in lines.splitlines()]
        tables[table] = {r[pk]: normalized(r) for r in rows}
    return tables


def rejected(*args):
    result = subprocess.run([*CLI, *args], capture_output=True, text=True, timeout=25)
    assert result.returncode != 0 and not result.stdout, "Expected rejection before a committed change"


def exercise(label, start):
    args = ["run", "--run-id", label + "-a", "--events", "9", "--interval", "0.10",
            "--seed", "11", "--start-at", start.isoformat()]
    preview = subprocess.check_output([*CLI, *args, "--preview"])
    assert preview == subprocess.check_output([*CLI, *args, "--preview"])
    rejected(*args, "--events", "0")
    receipts = []
    with subprocess.Popen([*CLI, *args], stdout=subprocess.PIPE, text=True) as proc:
        times = []
        for line in proc.stdout:
            info = json.loads(line)
            if "row" in info:
                times.append(time.monotonic())
                receipts.append(info)
            else:
                assert info == {"committed": 9, "interrupted": False}
        assert proc.wait() == 0 and len(times) == 9
        assert times[-1] - times[0] >= .75, "Configured pacing did not apply"
    assert [r["action"] for r in receipts] == [json.loads(l)["action"] for l in preview.splitlines()]
    rejected(*args)  # A retry of a committed run cannot create duplicate activity.
    summary = []

    def interrupt_after_cycle(**receipt):
        if "row" in receipt:
            receipts.append(json.loads(json.dumps(receipt, default=str)))
            if receipt["step"] == 9:
                signal.raise_signal(signal.SIGINT)
        else:
            summary.append(receipt)

    # Deliver the same SIGINT as Ctrl+C at an exact commit boundary, without
    # relying on a visible Windows console. All writes and signal handling are real.
    with patch.object(simulate, "emit", interrupt_after_cycle):
        simulate.main(["run", "--run-id", label+"-b", "--seed", "22", "--events", "18",
                       "--start-at", (start + timedelta(days=70)).isoformat(), "--interval", "0.05"])
    assert summary == [{"committed": 9, "interrupted": True}] and len(receipts) == 18
    for group in (receipts[:9], receipts[9:]):
        project, card, floor, _, other, _, sale, revision, cancelled = [r["row"] for r in group]
        amount = Decimal(str(floor["area_sqft"])) * Decimal(str(card["inr_per_sqft"]))
        assert sale["status"] == "sold" and sale["booked_rate_id"] == card["rate_id"]
        assert Decimal(str(sale["booked_inr"])) == amount.quantize(Decimal(".01"))
        assert revision["rate_id"] != card["rate_id"] and cancelled["floor_id"] == other["floor_id"]
        print(json.dumps(dict(project=project, original_rate=card, sold=sale,
                              later_rate=revision, cancelled=cancelled), default=str), flush=True)
    sold = str(receipts[6]["row"]["floor_id"])
    rejected("start", "--floor-id", sold)
    rejected("cancel", "--floor-id", sold)
    rate = receipts[1]["row"]
    rejected("rate", "--city", rate["city"], "--price", "1", "--at", str(rate["effective_from"]))
    return receipts


def reconcile(receipts, original, begin):
    expected_db = {table: rows.copy() for table, rows in original.items()}
    expected_events = defaultdict(list)
    for receipt in receipts:
        row = normalized(receipt["row"])
        action = receipt["action"]
        table = {"project": "projects", "rate": "rate_cards"}.get(action, "floors")
        key = row[KEYS[table]]
        prior = expected_db[table].get(key)
        if action == "cancel":
            assert prior == row
            del expected_db[table][key]
            expected_events[table].extend([(key, "d", prior, None), (key, None, None, None)])
        else:
            op = "c" if action in ("project", "floor", "rate") else "u"
            assert (prior is None) == (op == "c")
            expected_events[table].append((key, op, prior, row))
            expected_db[table][key] = row
    assert source() == expected_db
    assert all(expected_db[t][k] == r for t, rows in original.items() for k, r in rows.items())
    for table, expected in expected_events.items():
        pair = (PREFIX + table, 0)
        start = begin[pair]
        end = start + len(expected)
        wait(lambda: positions()[pair] >= end, "CDC catch-up")
        actual = []
        for key, event in records(table, start, end):
            if event is None:
                actual.append((key, None, None, None))
            else:
                actual.append((key, event["op"], event["before"] and normalized(event["before"]),
                               event["after"] and normalized(event["after"])))
        assert actual == expected, table
        print(f"PASS {pair[0]} partition 0 offsets {start}..{end-1}: {len(expected)} records")
    final = positions()
    assert all(final[PREFIX+t, 0] == begin[PREFIX+t, 0] + len(expected_events[t]) for t in KEYS)
    assert running()
    assert query("postgres", "SELECT count(*) FROM pg_stat_activity WHERE application_name='construction-simulator'") == "0"
    print("PASS exact final database state, original rows, writer shutdown and live connector")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run-id", required=True, help="fresh label for both acceptance projects")
    parser.add_argument("--start-at", required=True, type=simulate.timestamp)
    args = parser.parse_args()
    assert running()
    original, begin = source(), positions()
    receipts = exercise(args.run_id, args.start_at)
    reconcile(receipts, original, begin)
