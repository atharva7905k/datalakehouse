"""
transform_to_gold.py
Reads silver-layer per-minute aggregates for ALL metric types and
produces a single gold-layer "system health summary" -- overall
min/max/avg per metric across the whole observed period. This is the
business-level, ready-to-dashboard layer.
"""

import sys
import json
import sqlite3
import tempfile
from pathlib import Path
from datetime import datetime, timezone

sys.path.append(str(Path(__file__).parent.parent.parent))
from configs.settings import SILVER_BUCKET, GOLD_BUCKET, CATALOG_DB_PATH
from ingestion.minio_client import get_s3_client, ensure_buckets_exist
from catalog.query_lakehouse import get_duckdb_connection

METRIC_VALUE_FIELD = {
    "cpu": "avg_cpu_percent",
    "memory": "avg_memory_used_mb",
    "disk_io": "avg_read_bytes_per_sec",
}


def build_gold_summary() -> None:
    conn = sqlite3.connect(CATALOG_DB_PATH)
    silver_rows = conn.execute(
        "SELECT metric_type, minio_object_key FROM telemetry_batches WHERE data_layer = 'silver'"
    ).fetchall()
    conn.close()

    if not silver_rows:
        print("No silver batches found -- run transform_to_silver.py first.")
        return

    by_metric = {}
    for metric_type, key in silver_rows:
        by_metric.setdefault(metric_type, []).append(key)

    con = get_duckdb_connection()
    summary = {}
    source_keys = []

    for metric_type, keys in by_metric.items():
        value_field = METRIC_VALUE_FIELD[metric_type]
        s3_paths = [f"s3://{SILVER_BUCKET}/{k}" for k in keys]
        source_keys.extend(keys)
        paths_sql_array = "[" + ", ".join(f"'{p}'" for p in s3_paths) + "]"

        result = con.execute(f"""
            SELECT MIN(val) AS min_val, MAX(val) AS max_val, AVG(val) AS avg_val
            FROM (
                SELECT r.* FROM read_json_auto({paths_sql_array}, records=true) AS t,
                     UNNEST(t.records) AS tbl(r)
            ) AS unnested(minute, val, sample_count)
        """).fetchone()

        summary[metric_type] = {"min": result[0], "max": result[1], "avg": round(result[2], 2)}

    now = datetime.now(timezone.utc)
    gold_payload = {
        "summary_type": "system_health_overview",
        "generated_at": now.isoformat(),
        "metrics": summary,
    }

    with tempfile.NamedTemporaryFile(mode="w", suffix=".json", delete=False) as tmp:
        json.dump(gold_payload, tmp, indent=2)
        tmp_path = Path(tmp.name)

    file_size = tmp_path.stat().st_size
    safe_ts = now.strftime("%Y%m%dT%H%M%S%f")
    gold_key = f"gold/system_health/{safe_ts}.json"

    s3 = get_s3_client()
    ensure_buckets_exist(s3)
    s3.upload_file(str(tmp_path), GOLD_BUCKET, gold_key)
    tmp_path.unlink()
    print(f"Uploaded gold summary to s3://{GOLD_BUCKET}/{gold_key}")
    print(json.dumps(gold_payload, indent=2))

    conn = sqlite3.connect(CATALOG_DB_PATH)
    conn.execute(
        """
        INSERT INTO telemetry_batches
            (minio_bucket, minio_object_key, data_layer, metric_type,
             record_count, batch_start_ts, batch_end_ts, file_size_bytes)
        VALUES (?, ?, 'gold', 'all', ?, ?, ?, ?)
        """,
        (GOLD_BUCKET, gold_key, len(summary), now.isoformat(), now.isoformat(), file_size),
    )
    for source_key in source_keys:
        conn.execute(
            "INSERT INTO lineage (source_object_key, derived_object_key, transformation) VALUES (?, ?, ?)",
            (source_key, gold_key, "system_health_overview(min/max/avg)"),
        )
    conn.commit()
    conn.close()
    print(f"Catalog updated: 1 gold batch row + {len(source_keys)} lineage row(s).")


if __name__ == "__main__":
    build_gold_summary()