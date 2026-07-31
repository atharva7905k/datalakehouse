"""
query_lakehouse.py
Connects DuckDB directly to MinIO (S3-compatible) and queries bronze-
layer telemetry JSON files, plus cross-references the SQLite catalog
to show which batches actually exist.

DuckDB has no idea about our "catalog" concept -- it just reads files.
The SQLite catalog stays the source of truth for *what* exists and
*where*; DuckDB is the query engine that reads the *content* once we
know which objects to look at.
"""

import sys
import sqlite3
import duckdb
from pathlib import Path

sys.path.append(str(Path(__file__).parent.parent))
from configs.settings import (
    MINIO_ENDPOINT_URL, MINIO_ACCESS_KEY, MINIO_SECRET_KEY,
    BRONZE_BUCKET, CATALOG_DB_PATH,
)


def get_duckdb_connection() -> duckdb.DuckDBPyConnection:
    """
    Configures DuckDB's httpfs extension to treat MinIO as an S3
    endpoint. url_style='path' matches the same addressing style we
    used for boto3 -- MinIO needs bucket-in-path, not virtual-hosted.
    """
    con = duckdb.connect()
    con.execute("INSTALL httpfs;")
    con.execute("LOAD httpfs;")

    endpoint = MINIO_ENDPOINT_URL.replace("http://", "").replace("https://", "")

    con.execute(f"SET s3_endpoint = '{endpoint}';")
    con.execute(f"SET s3_access_key_id = '{MINIO_ACCESS_KEY}';")
    con.execute(f"SET s3_secret_access_key = '{MINIO_SECRET_KEY}';")
    con.execute("SET s3_url_style = 'path';")
    con.execute("SET s3_use_ssl = false;")  # local MinIO has no TLS cert configured

    return con


def list_batches_from_catalog(metric_type: str | None = None, data_layer: str = "bronze") -> list[str]:
    """
    Source of truth for WHICH objects exist -- always ask SQLite first,
    never guess or glob against MinIO directly. Filters by data_layer
    to avoid mixing bronze/silver/gold object keys, which live in
    different buckets.
    """
    conn = sqlite3.connect(CATALOG_DB_PATH)
    try:
        if metric_type:
            rows = conn.execute(
                "SELECT minio_object_key FROM telemetry_batches WHERE metric_type = ? AND data_layer = ?",
                (metric_type, data_layer),
            ).fetchall()
        else:
            rows = conn.execute(
                "SELECT minio_object_key FROM telemetry_batches WHERE data_layer = ?",
                (data_layer,),
            ).fetchall()
        return [r[0] for r in rows]
    finally:
        conn.close()


def query_metric_type(metric_type: str, data_layer: str = "bronze") -> None:
    conn = sqlite3.connect(CATALOG_DB_PATH)
    rows = conn.execute(
        "SELECT minio_bucket, minio_object_key FROM telemetry_batches WHERE metric_type = ? AND data_layer = ?",
        (metric_type, data_layer),
    ).fetchall()
    conn.close()

    if not rows:
        print(f"No batches found in catalog for metric_type={metric_type}, layer={data_layer}")
        return

    con = get_duckdb_connection()
    s3_paths = [f"s3://{bucket}/{key}" for bucket, key in rows]
    paths_sql_array = "[" + ", ".join(f"'{p}'" for p in s3_paths) + "]"

    print(f"\nQuerying {len(s3_paths)} {metric_type} {data_layer} batch(es) via DuckDB...\n")

    if data_layer == "bronze":
        result = con.execute(f"""
            SELECT metric_type, COUNT(*) AS total_records,
                   MIN(timestamp) AS earliest_ts, MAX(timestamp) AS latest_ts
            FROM (
                SELECT r.* FROM read_json_auto({paths_sql_array}, records=true) AS t,
                     UNNEST(t.records) AS tbl(r)
            )
            GROUP BY metric_type
        """).fetchall()
    else:  # silver -- no metric_type column inside records, just show the aggregates
        result = con.execute(f"""
            SELECT r.* FROM read_json_auto({paths_sql_array}, records=true) AS t,
                 UNNEST(t.records) AS tbl(r)
            ORDER BY r.minute
        """).fetchall()

    for row in result:
        print(row)


if __name__ == "__main__":
    if len(sys.argv) not in (2, 3):
        print("Usage: python catalog/query_lakehouse.py <cpu|memory|disk_io> [bronze|silver]")
        sys.exit(1)
    layer = sys.argv[2] if len(sys.argv) == 3 else "bronze"
    query_metric_type(sys.argv[1], layer)