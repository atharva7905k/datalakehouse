"""Independent Stage 7 reconciliation and publication acceptance on the approved cut."""
import argparse
from collections import Counter
from contextlib import closing
from datetime import timedelta
from decimal import Decimal, ROUND_HALF_UP
from io import BytesIO
import sys
from unittest.mock import patch
from zoneinfo import ZoneInfo

from botocore.exceptions import ClientError
import pyarrow as pa
from stage1 import ROOT

sys.path.insert(0, str(ROOT))
from construction import gold as g
from construction.silver_rows import FIELDS, instant

IST = ZoneInfo("Asia/Kolkata")


def month(t):
    return t.astimezone(IST).date().replace(day=1)


def rounded(n, d):
    if d:
        return (Decimal(n) / d).quantize(Decimal(".000001"), rounding=ROUND_HALF_UP)


def reconcile(rows, at, *, counts=(6, 17, 9), sold_count=8, booked_total=Decimal("71187965.25")):
    with closing(g.silver.source()) as pg:
        source = {t: [dict(zip(cols, row)) for row in pg.execute(f"SELECT {','.join(cols)} FROM construction.{t}")]
                  for t, cols in FIELDS.items()}
    projects, floors, cards = (source[t] for t in ("projects", "floors", "rate_cards"))
    assert (len(projects), len(floors), len(cards)) == counts
    assert Counter(f["status"] for f in floors) == {"planned":3, "under_construction":3, "completed":3, "sold":sold_count}
    assert sum(f["booked_inr"] for f in floors if f["sold_at"]) == booked_total
    by_id = {p["project_id"]: p for p in projects}
    def estimate(f, t):
        candidates = [c for c in cards if c["city"] == by_id[f["project_id"]]["city"] and c["effective_from"] <= t]
        rate = max(candidates, key=lambda c: c["effective_from"])
        return (f["area_sqft"] * rate["inr_per_sqft"]).quantize(Decimal(".01"), rounding=ROUND_HALF_UP)

    lookup = {(r["grain"], r["city"], r["project_id"], r["month"], r["metric"]): r for r in rows}
    assert len(lookup) == len(rows)
    groups = [("overall", None, None, projects)]
    for city in sorted({p["city"] for p in projects}):
        groups.append(("city", city, None, [p for p in projects if p["city"] == city]))
    groups.extend(("project", p["city"], p["project_id"], [p]) for p in projects)
    assert any(not any(f["project_id"] == p["project_id"] for f in floors) for p in projects)
    for grain, city, pid, group in groups:
        active = [f for f in floors if by_id[f["project_id"]] in group]
        sold = [f for f in active if f["status"] == "sold"]
        finished = [f for f in active if f["status"] in ("sold","completed")]
        inventory = [f for f in active if f["status"] == "completed"]
        unsold = [f for f in active if f["status"] != "sold"]
        def check(metric, value, n, d, eligible, m=None):
            r = lookup.pop((grain, city, pid, m, metric))
            assert (r["value"], r["numerator"], r["denominator"], r["eligible_count"], r["missing_count"]) == (
                value, n, d, eligible, 0), (r, value, n, d, eligible)
            assert r["reporting_at"] == at and r["project_name"] == (group[0]["project_name"] if pid else None)
            assert r["is_closed"] == (m < month(at) if m else None)
        for name, n in dict(projects=len(group), floors=len(active),
                            **{s: sum(f["status"] == s for f in active)
                               for s in ("planned", "under_construction", "completed", "sold")}).items():
            check(name, n, n, None, n)
        for name, n, d in (("construction_progress", len(finished), len(active)),
                           ("sales_conversion", len(sold), len(finished))):
            check(name, rounded(100*n, d), n, d, d)
        booked = sum(f["booked_inr"] for f in sold)
        hist = sum(estimate(f, f["completed_at"]) for f in finished)
        pipeline = sum(estimate(f, at) for f in unsold)
        stock = sum(estimate(f, at) for f in inventory)
        for name, value, obs in (("booked_sales_value", booked, sold), ("completed_construction_value", hist, finished),
                                 ("unsold_pipeline_value", pipeline, unsold), ("completed_unsold_value", stock, inventory)):
            check(name, value, value, None, len(obs))
        for name, obs, start, end in (("avg_construction_days", finished, "construction_started_at", "completed_at"),
                                      ("avg_completion_to_sale_days", sold, "completed_at", "sold_at")):
            elapsed = sum((f[end]-f[start] for f in obs), timedelta())
            seconds = Decimal(elapsed // timedelta(microseconds=1)) / 1000000
            check(name, rounded(seconds, 86400*len(obs)), seconds, len(obs), len(obs))
        print(grain, city, pid, len(group), len(active), len(finished), len(sold), booked, hist, pipeline, stock)
        m = min(month(p["created_at"]) for p in projects)
        previous, previous_count = None, 0
        while m <= month(at):
            sales = [f for f in sold if month(f["sold_at"]) == m]
            amount = sum(f["booked_inr"] for f in sales)
            growth = rounded(100*(amount-previous), previous) if previous and m < month(at) else None
            check("monthly_booked_sales", amount, amount, None, len(sales), m)
            check("monthly_booked_growth", growth, amount, previous, len(sales)+previous_count, m)
            if grain == "overall" and (amount or growth is not None):
                print("month", m, amount, growth)
            previous, previous_count = amount, len(sales)
            m = (m + timedelta(days=32)).replace(day=1)
    assert not lookup
    print("PASS independent PostgreSQL reconciliation of every published metric, component, month and grain")


def edge_cases(tables, manifest):
    at = instant(manifest["reporting_at"])
    def overall(data):
        return {r["metric"]: r for r in g.calculate(data, at, "fixture").to_pylist()
                if r["grain"] == "overall" and r["month"] is None}
    empty = overall({k: t.slice(0, 0) for k, t in tables.items()})
    assert empty["floors"]["value"] == empty["unsold_pipeline_value"]["value"] == 0
    assert empty["sales_conversion"]["value"] is None and empty["avg_construction_days"]["value"] is None
    fs = tables["floors"].to_pylist()
    sold = next(f for f in fs if f["sold_at"])
    sold["completed_at"] = sold["sold_at"] + timedelta(days=10000)
    sold["construction_started_at"] = None
    partial = overall({**tables, "rate_cards": tables["rate_cards"].slice(0, 0),
                       "floors": pa.Table.from_pylist(fs, schema=tables["floors"].schema)})
    for name, count in (("completed_construction_value", 11), ("unsold_pipeline_value", 9), ("completed_unsold_value", 3)):
        assert partial[name]["value"] is None and partial[name]["missing_count"] == count
    for name in ("avg_construction_days", "avg_completion_to_sale_days"):
        assert partial[name]["missing_count"] == 1
    assert partial["booked_sales_value"]["value"] == Decimal("71187965.25")
    # The July Pune booking happened at midnight IST (the previous UTC day).
    cards = tables["rate_cards"].to_pylist()
    pune = sorted((f for f in fs if f["project_id"] == 1 and f["sold_at"]), key=lambda f: f["sold_at"])
    june, july = pune
    assert (june["booked_inr"], july["booked_inr"]) == (1010*5000, 1020*5500)
    assert month(july["sold_at"]).month == 7 and month(july["sold_at"]-timedelta(microseconds=1)).month == 6
    # A card effective immediately before the June sale would change its price if Gold rebooked it.
    cards.append(dict(rate_id=999999, city="Pune", inr_per_sqft=Decimal("123456.78"),
                      effective_from=june["sold_at"]-timedelta(microseconds=1)))
    altered = overall({**tables, "rate_cards": pa.Table.from_pylist(cards, schema=tables["rate_cards"].schema)})
    assert altered["booked_sales_value"]["value"] == Decimal("71187965.25")
    print("PASS empty inputs, missing rates, invalid durations, immutable bookings and IST midnight")


def recovery(catalog, older, newer):
    previous = g.build(older)
    def head():
        table = catalog.load_table(g.TABLE)
        return table.current_snapshot().snapshot_id, len(table.snapshots()), table.scan().to_arrow()
    old, count, original = head()
    assert old == previous["snapshot_id"]
    stage = g.stage_snapshot
    def interrupt(*args):
        stage(*args)
        raise InterruptedError("before catalog commit")
    def interrupted(fn):
        try:
            fn()
        except InterruptedError:
            return
        raise AssertionError("Interruption did not occur")
    with patch.object(g, "stage_snapshot", interrupt):
        interrupted(lambda: g.build(newer))
    visible, n, rows = head()
    assert visible == old and n == count and rows.equals(original)
    link = g.link_snapshot
    def stop(db, run, snap):
        if run == newer:
            raise InterruptedError("after Iceberg commit")
        link(db, run, snap)
    with patch.object(g, "link_snapshot", stop):
        interrupted(lambda: g.build(newer))
    new, n, rows = head()
    assert new != old and n == count+1 and set(rows["silver_run_id"].to_pylist()) == {newer}
    with closing(g.get_connection()) as db:
        assert db.execute("SELECT gold_snapshot_id FROM cdc_runs WHERE run_id=?", (newer,)).fetchone() == (None,)
    assert g.build(newer)["snapshot_id"] == new and head()[1] == n
    print("PASS pre-commit interruption preserved", old, "and post-commit recovery linked", new, "without a duplicate")


def run(drill):
    store, catalog = g.clients()
    with closing(store), closing(g.get_connection()) as db:
        m, tables = g.inputs(db, store, None)
        get = store.get_object
        def corrupt(**kwargs):
            if kwargs["Key"] == m["outputs"]["floors_history"]["key"]:
                return {"Body": BytesIO(b"x"*m["outputs"]["floors_history"]["size_bytes"])}
            return get(**kwargs)
        with patch.object(store, "get_object", corrupt):
            try:
                g.inputs(db, store, m["run_id"])
            except ValueError as e:
                assert "integrity failure: floors_history" in str(e)
            else:
                raise AssertionError("Accepted wrong hash with correct length")
        edge_cases(tables, m)
        if drill:
            cuts = [r[0] for r in db.execute("SELECT run_id FROM cdc_runs ORDER BY reporting_at,run_id")]
            assert len(cuts) == 2
            recovery(catalog, *cuts)
        first = g.build()
        table = catalog.load_table(g.TABLE)
        assert g.build() == first and len(catalog.load_table(g.TABLE).snapshots()) == len(table.snapshots())
        assert first["snapshot_id"] == table.current_snapshot().snapshot_id
        assert db.execute("SELECT gold_snapshot_id FROM cdc_runs WHERE run_id=?", (m["run_id"],)).fetchone() == (first["snapshot_id"],)
        rows = table.scan(snapshot_id=first["snapshot_id"]).to_arrow().to_pylist()
        assert all(r["silver_run_id"] == m["run_id"] for r in rows)
        reconcile(rows, instant(m["reporting_at"]))
        for op in (lambda: store.list_objects_v2(Bucket=g.GOLD_BUCKET, Prefix="gold/"),
                   lambda: store.get_object(Bucket=g.BRONZE_BUCKET, Key="construction/buildco.construction.floors/0/0.json"),
                   lambda: store.put_object(Bucket=g.SILVER_BUCKET, Key=m["outputs"]["projects"]["key"], Body=b"", IfNoneMatch="*")):
            try:
                op()
            except ClientError as e:
                assert e.response["ResponseMetadata"]["HTTPStatusCode"] == 403
            else:
                raise AssertionError("Unexpected access outside Gold policy")
        print("PASS scoped access and repeat publication", first, "live bytes", sum(t.file.file_size_in_bytes for t in table.scan().plan_files()))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--publication-drill", action="store_true", help="exercise the two Silver cuts before publishing the newer cut")
    run(parser.parse_args().publication_drill)
