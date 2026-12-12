"""Publish construction business metrics from one immutable Silver run."""
import argparse
from contextlib import closing
from decimal import Decimal, ROUND_HALF_UP, localcontext
import json
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
from pyiceberg.io.pyarrow import _dataframe_to_data_files
from pyiceberg.table import DataScan

from catalog.init_catalog import get_connection
from configs.storage import BRONZE_BUCKET, SILVER_BUCKET, GOLD_BUCKET
from construction import silver
from construction.silver_rows import FIELDS, PK, history_schema, instant, require
from iceberg.setup_iceberg import open_catalog
from ingestion.minio_client import s3_client

TABLE = "construction_gold.metrics"
LOCATION = f"s3://{GOLD_BUCKET}/construction/metrics"
SQL = Path(__file__).parent / "sql/gold/metrics.sql"
NUMBER = pa.decimal128(38, 6)
SCHEMA = pa.schema(dict(metric=pa.string(), grain=pa.string(), city=pa.string(), project_id=pa.int64(),
                       project_name=pa.string(), month=pa.date32(), is_closed=pa.bool_(), unit=pa.string(),
                       value=NUMBER, numerator=NUMBER, denominator=NUMBER, eligible_count=pa.int64(),
                       missing_count=pa.int64(), reporting_at=pa.timestamp("us", tz="UTC"), silver_run_id=pa.string()))


def clients():
    cred = json.loads((silver.SECRETS / "gold-publisher.json").read_text())
    keys = cred["accessKey"], cred["secretKey"]
    return s3_client(*keys), open_catalog(*keys, **{"s3.region": "us-east-1"})


def inputs(db, store, run_id):
    row = db.execute("""SELECT run_id,reporting_at,manifest_json FROM cdc_runs
        WHERE ? IS NULL OR run_id=? ORDER BY reporting_at DESC, run_id DESC LIMIT 1""", (run_id, run_id)).fetchone()
    require(row, "No matching published Silver run")
    m = json.loads(row[2])
    base = {k: v for k, v in m.items() if k not in ("outputs", "run_id")}
    require(row[:2] == (m["run_id"], m["reporting_at"]) and
            silver.digest(silver.canonical(base).encode()) == m["run_id"], "Silver manifest identity mismatch")
    require(m["transform_version"] == silver.VERSION and m["cluster_id"] == silver.b.CLUSTER and
            m["input_bucket"] == BRONZE_BUCKET and set(m["inputs"]) == set(silver.b.TOPICS),
            "Unsupported Silver input")
    expected = {n for t in FIELDS for n in (t, t + "_history")}
    require(set(m["outputs"]) == expected, "Incomplete Silver output set")
    tables = {}
    for topic, cut in m["inputs"].items():
        table = topic.rsplit(".", 1)[1]
        require(cut["topic_id"] and cut["partition"] == cut["start"] == 0, "Unexpected input range")
        for name in (table, table + "_history"):
            output = m["outputs"][name]
            key = f"construction/runs/{m['run_id']}/{name}.parquet"
            require((output["bucket"], output["key"]) == (SILVER_BUCKET, key), "Invalid Silver path")
            with closing(store.get_object(Bucket=SILVER_BUCKET, Key=key)["Body"]) as stream:
                raw = stream.read()
            require(len(raw) == output["size_bytes"] and silver.digest(raw) == output["sha256"],
                    f"Silver file integrity failure: {name}")
            arr = pq.read_table(pa.BufferReader(raw))
            schema = pa.schema(FIELDS[table]) if name == table else history_schema(table)
            require(schema.equals(arr.schema) and len(arr) == output["rows"], f"Invalid Silver output: {name}")
            if name == table:
                keys = arr[PK[table]].to_pylist()
                require(None not in keys and len(set(keys)) == len(keys), "Invalid Silver entity keys")
                tables[name] = arr
            else:
                require(arr["kafka_offset"].to_pylist() == list(range(cut["end"])), "Incomplete Silver history")
    return m, tables


def calculate(tables, at, run_id):
    rows = []
    with closing(duckdb.connect()) as con, localcontext() as ctx:
        ctx.prec = 60
        con.execute("SET TimeZone='UTC'")
        con.execute("SET threads=1")
        for name, arr in tables.items():
            con.register(name, arr)
        con.execute("CREATE TEMP TABLE report AS SELECT ?::TIMESTAMPTZ AS at_time", [at])
        con.execute(SQL.read_text())

        def add(metric, unit, value, numerator, denominator, eligible, missing=0):
            rows.append(dict(**dims, metric=metric, unit=unit, value=value, numerator=numerator,
                             denominator=denominator, eligible_count=eligible, missing_count=missing,
                             reporting_at=at, silver_run_id=run_id))

        def ratio(n, d, factor):
            if d:
                return (Decimal(n) * factor / d).quantize(Decimal(".000001"), rounding=ROUND_HALF_UP)

        for view in ("totals", "months"):
            for r in con.execute("SELECT * FROM " + view).to_arrow_table().to_pylist():
                dims = {k: r.get(k) for k in ("grain", "city", "project_id", "project_name", "month")}
                dims["is_closed"] = r.get("closed")
                if view == "months":
                    n, d, missing = r["amount"], r["previous_amount"], r["missing"]
                    add("monthly_booked_sales", "INR", None if missing else n, n, None, r["sold"], missing)
                    missing += r["previous_missing"] or 0
                    growth = ratio(n-d, d, 100) if d and r["closed"] and not missing else None
                    add("monthly_booked_growth", "percent", growth, n, d, r["sold"]+(r["previous_sold"] or 0), missing)
                    continue
                for name in ("projects", "floors", "planned", "under_construction", "completed", "sold"):
                    add(name, "count", r[name], r[name], None, r[name])
                for name, n, d in (("construction_progress", "finished", "floors"), ("sales_conversion", "sold", "finished")):
                    add(name, "percent", ratio(r[n], r[d], 100), r[n], r[d], r[d])
                for name, amount, eligible, missing in (
                    ("completed_construction_value", "completion_inr", "finished", "completion_missing"),
                    ("booked_sales_value", "booked_inr", "sold", "booked_missing"),
                    ("unsold_pipeline_value", "pipeline_inr", "unsold", "pipeline_missing"),
                    ("completed_unsold_value", "completed_unsold_inr", "completed", "inventory_missing"),
                ):
                    add(name, "INR", None if r[missing] else r[amount], r[amount], None, r[eligible], r[missing])
                for name, prefix, eligible in (("avg_construction_days", "build", "finished"),
                                               ("avg_completion_to_sale_days", "sale", "sold")):
                    seconds, count = Decimal(r[prefix+"_us"]) / 1000000, r[prefix+"_count"]
                    add(name, "days", ratio(seconds, count*86400, 1), seconds, count, r[eligible], r[eligible]-count)
    result = pa.Table.from_pylist(rows, schema=SCHEMA).sort_by([(k, "ascending") for k in KEY])
    keys = result.select(KEY).to_pylist()
    require(len({tuple(k.values()) for k in keys}) == len(rows), "Duplicate metric key")
    return result


KEY = ["metric", "grain", "city", "project_id", "month"]


def verify_scan(scan, metrics):
    stored = scan.to_arrow().cast(SCHEMA).sort_by([(k, "ascending") for k in KEY])
    require(stored.equals(metrics), "Gold snapshot rows differ from calculated metrics")


def stage_snapshot(txn, table, metrics, props):
    # Use the same Arrow writer as Transaction.append, exchanging all files in one snapshot.
    with txn.update_snapshot(snapshot_properties=props).overwrite() as update:
        if table:
            for task in table.scan().plan_files():
                update.delete_data_file(task.file)
        for file in _dataframe_to_data_files(txn.table_metadata, metrics, txn._table.io, update.commit_uuid):
            update.append_data_file(file)
    verify_scan(DataScan(txn.table_metadata, txn._table.io), metrics)


def link_snapshot(db, run_id, snapshot_id):
    updated = db.execute("""UPDATE cdc_runs SET gold_snapshot_id=? WHERE run_id=?
                         AND (gold_snapshot_id IS NULL OR gold_snapshot_id=?)""", (snapshot_id, run_id, snapshot_id))
    require(updated.rowcount == 1, "Gold lineage conflict")


def build(run_id=None):
    store, catalog = clients()
    with closing(store), closing(get_connection()) as db, db:
        db.execute("BEGIN IMMEDIATE")
        if "gold_snapshot_id" not in {r[1] for r in db.execute("PRAGMA table_info(cdc_runs)")}:
            db.execute("ALTER TABLE cdc_runs ADD COLUMN gold_snapshot_id INTEGER")
        m, tables = inputs(db, store, run_id)
        run_id = m["run_id"]
        metrics = calculate(tables, instant(m["reporting_at"]), run_id)
        props = {"silver-run-id": run_id, "silver-manifest-sha256": silver.digest(silver.canonical(m).encode()),
                 "gold-version": "1", "reporting-at": m["reporting_at"]}
        catalog.create_namespace_if_not_exists("construction_gold")
        table = catalog.load_table(TABLE) if catalog.table_exists(TABLE) else None
        target = None
        if table:
            require(table.location() == LOCATION, "Unexpected Gold location")
            for snap in table.snapshots():
                prior_run = snap.summary["silver-run-id"]
                link_snapshot(db, prior_run, snap.snapshot_id)
                if prior_run == run_id:
                    require(all(snap.summary[k] == v for k, v in props.items()), "Gold snapshot identity conflict")
                    target = snap.snapshot_id
        if target is None:
            require(db.execute("SELECT gold_snapshot_id FROM cdc_runs WHERE run_id=?", (run_id,)).fetchone() == (None,),
                    "Previously recorded Gold snapshot is missing")
            if table and table.current_snapshot():
                require(m["reporting_at"] >= table.current_snapshot().summary["reporting-at"], "Refusing stale Gold cut")
            txn = table.transaction() if table else catalog.create_table_transaction(TABLE, schema=SCHEMA, location=LOCATION)
            with txn:
                stage_snapshot(txn, table, metrics, props)
            table = catalog.load_table(TABLE)
            target = table.current_snapshot().snapshot_id
        verify_scan(table.scan(snapshot_id=target), metrics)
        link_snapshot(db, run_id, target)
        return dict(silver_run_id=run_id, snapshot_id=target, rows=len(metrics), reporting_at=m["reporting_at"])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run-id", help="published Silver run (default: latest)")
    print(json.dumps(build(parser.parse_args().run_id)))
