"""
transform_to_silver.py
Reads all bronze-layer batches for a given metric_type via DuckDB,
computes per-minute aggregates, writes the result as a new silver-layer
JSON file in MinIO, and records both the new silver asset AND the
bronze->silver lineage relationship in the catalog.

Usage:
    python ingestion/telemetry/transform_to_silver.py <metric_type>
"""

import sys
import json
import sqlite3
import tempfile
from pathlib import Path
from datetime import datetime, timezone

sys.path.append(str(Path(__file__).parent.parent.parent))
from configs.settings import BRONZE_BUCKET, SILVER_BUCKET, CATALOG_DB_PATH
from ingestion.minio_client import get_s3_client, ensure_buckets_exist
from catalog.query_lakehouse import get_duckdb_connection, list_batches_from_catalog

VALID_METRIC_TYPES = ("cpu", "memory", "disk_io")

# Which raw field to average, per metric type -- this is the one
# thing that differs structurally between metric types.
AGG_FIELD = {
    "cpu": "cpu_percent",
    "memory": "memory_used_mb",
    "disk_io": "read_bytes_per_sec",
}


def transform(metric_type: str) -> None:
    if metric_type not in VALID_METRIC_TYPES:
        print(f"Error: metric_type must be one of {VALID_METRIC_TYPES}")
        sys.exit(1)

    bronze_keys = list_batches_from_catalog(metric_type)
    if not bronze_keys:
        print(f"No bronze batches found for metric_type={metric_type}")
        return

    s3_paths = [f"s3://{BRONZE_BUCKET}/{key}" for key in bronze_keys]
    paths_sql_array = "[" + ", ".join(f"'{p}'" for p in s3_paths) + "]"
    agg_field = AGG_FIELD[metric_type]

    con = get_duckdb_connection()

    print(f"Aggregating {len(s3_paths)} {metric_type} bronze batch(es) into per-minute averages...")
    result = con.execute(f"""
        SELECT
            date_trunc('minute', timestamp) AS minute_bucket,
            AVG({agg_field}) AS avg_value,
            COUNT(*) AS sample_count
        FROM (
            SELECT r.*
            FROM read_json_auto({paths_sql_array}, records=true) AS t,
                 UNNEST(t.records) AS tbl(r)
        )
        GROUP BY minute_bucket
        ORDER BY minute_bucket
    """).fetchall()

    if not result:
        print("No records aggregated -- nothing to write.")
        return

    silver_records = [
        {"minute": row[0].isoformat(), "avg_" + agg_field: row[1], "sample_count": row[2]}
        for row in result
    ]

    now = datetime.now(timezone.utc)
    silver_payload = {
        "metric_type": metric_type,
        "aggregation": "per_minute_average",
        "source_bronze_object_count": len(bronze_keys),
        "generated_at": now.isoformat(),
        "records": silver_records,
    }

    with tempfile.NamedTemporaryFile(mode="w", suffix=".json", delete=False) as tmp:
        json.dump(silver_payload, tmp, indent=2)
        tmp_path = Path(tmp.name)

    file_size = tmp_path.stat().st_size
    safe_ts = now.strftime("%Y%m%dT%H%M%S%f")
    silver_key = f"silver/telemetry/{metric_type}/{safe_ts}.json"

    s3 = get_s3_client()
    ensure_buckets_exist(s3)
    s3.upload_file(str(tmp_path), SILVER_BUCKET, silver_key)
    tmp_path.unlink()
    print(f"Uploaded silver asset to s3://{SILVER_BUCKET}/{silver_key}")

    conn = sqlite3.connect(CATALOG_DB_PATH)
    try:
        conn.execute(
            """
            INSERT INTO telemetry_batches
                (minio_bucket, minio_object_key, data_layer, metric_type,
                 record_count, batch_start_ts, batch_end_ts, file_size_bytes)
            VALUES (?, ?, 'silver', ?, ?, ?, ?, ?)
            """,
            (
                SILVER_BUCKET, silver_key, metric_type,
                len(silver_records), silver_records[0]["minute"],
                silver_records[-1]["minute"], file_size,
            ),
        )
        # Lineage: this silver file was derived from ALL the bronze
        # files that fed into it. One lineage row per source file
        # keeps it a proper many-to-many relationship.
        for bronze_key in bronze_keys:
            conn.execute(
                """
                INSERT INTO lineage (source_object_key, derived_object_key, transformation)
                VALUES (?, ?, ?)
                """,
                (bronze_key, silver_key, f"per_minute_average({agg_field})"),
            )
        conn.commit()
        print(f"Catalog updated: 1 silver batch row + {len(bronze_keys)} lineage row(s).")
    finally:
        conn.close()


if __name__ == "__main__":
    if len(sys.argv) != 2:
        print("Usage: python ingestion/telemetry/transform_to_silver.py <cpu|memory|disk_io>")
        sys.exit(1)
    transform(sys.argv[1])