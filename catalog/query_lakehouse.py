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


def list_batches_from_catalog(metric_type: str | None = None) -> list[str]:
    """
    Source of truth for WHICH objects exist -- always ask SQLite first,
    never guess or glob against MinIO directly. This is the whole
    point of having a catalog.
    """
    conn = sqlite3.connect(CATALOG_DB_PATH)
    try:
        if metric_type:
            rows = conn.execute(
                "SELECT minio_object_key FROM telemetry_batches WHERE metric_type = ?",
                (metric_type,),
            ).fetchall()
        else:
            rows = conn.execute("SELECT minio_object_key FROM telemetry_batches").fetchall()
        return [r[0] for r in rows]
    finally:
        conn.close()


def query_metric_type(metric_type: str) -> None:
    object_keys = list_batches_from_catalog(metric_type)
    if not object_keys:
        print(f"No batches found in catalog for metric_type={metric_type}")
        return

    con = get_duckdb_connection()

    # DuckDB's read_json_auto can take a LIST of S3 paths and treat
    # them as one logical table -- this is exactly the "query many
    # files as if it's one dataset" behavior that makes a lakehouse
    # useful instead of just a pile of files.
    s3_paths = [f"s3://{BRONZE_BUCKET}/{key}" for key in object_keys]
    paths_sql_array = "[" + ", ".join(f"'{p}'" for p in s3_paths) + "]"

    print(f"\nQuerying {len(s3_paths)} {metric_type} batch(es) via DuckDB...\n")

    result = con.execute(f"""
        SELECT
            metric_type,
            COUNT(*) AS total_records,
            MIN(timestamp) AS earliest_ts,
            MAX(timestamp) AS latest_ts
        FROM (
            SELECT r.*
            FROM read_json_auto({paths_sql_array}, records=true) AS t,
                 UNNEST(t.records) AS tbl(r)
        )
        GROUP BY metric_type
    """)
    # NOTE: read_json_auto on our batch structure returns one row per
    # FILE (with a nested `records` array), not one row per reading.
    # UNNEST expands that array so we can aggregate at the reading level.

    for row in result.fetchall():
        print(row)


if __name__ == "__main__":
    if len(sys.argv) != 2:
        print("Usage: python catalog/query_lakehouse.py <cpu|memory|disk_io>")
        sys.exit(1)
    query_metric_type(sys.argv[1])