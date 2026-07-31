"""
main.py
FastAPI layer exposing the lakehouse: catalog contents, DuckDB
aggregation queries, and lineage lookups, over HTTP.
"""

import sys
import sqlite3
from pathlib import Path
from fastapi import FastAPI, HTTPException

sys.path.append(str(Path(__file__).parent.parent))
from configs.settings import CATALOG_DB_PATH, BRONZE_BUCKET
from catalog.query_lakehouse import get_duckdb_connection, list_batches_from_catalog

app = FastAPI(title="Telemetry Lakehouse API")


@app.get("/health")
def health():
    """Confirms API, catalog, and MinIO are all reachable."""
    status = {"api": "ok", "catalog": "unknown", "minio": "unknown"}

    try:
        conn = sqlite3.connect(CATALOG_DB_PATH)
        conn.execute("SELECT 1")
        conn.close()
        status["catalog"] = "ok"
    except Exception as e:
        status["catalog"] = f"error: {e}"

    try:
        con = get_duckdb_connection()
        con.execute("SELECT 1")
        status["minio"] = "ok"
    except Exception as e:
        status["minio"] = f"error: {e}"

    overall_ok = status["catalog"] == "ok" and status["minio"] == "ok"
    return {"status": "healthy" if overall_ok else "degraded", **status}


@app.get("/telemetry/{metric_type}")
def telemetry_summary(metric_type: str, layer: str = "bronze"):
    """
    Aggregates all batches of a given metric_type + layer via DuckDB.
    layer defaults to bronze (raw); pass ?layer=silver for the
    per-minute averages instead.
    """
    if metric_type not in ("cpu", "memory", "disk_io"):
        raise HTTPException(400, "metric_type must be cpu, memory, or disk_io")

    conn = sqlite3.connect(CATALOG_DB_PATH)
    rows = conn.execute(
        "SELECT minio_bucket, minio_object_key FROM telemetry_batches WHERE metric_type = ? AND data_layer = ?",
        (metric_type, layer),
    ).fetchall()
    conn.close()

    if not rows:
        raise HTTPException(404, f"No {layer} batches found for {metric_type}")

    s3_paths = [f"s3://{bucket}/{key}" for bucket, key in rows]
    paths_sql_array = "[" + ", ".join(f"'{p}'" for p in s3_paths) + "]"

    con = get_duckdb_connection()
    if layer == "bronze":
        result = con.execute(f"""
            SELECT metric_type, COUNT(*) AS total_records,
                   MIN(timestamp) AS earliest_ts, MAX(timestamp) AS latest_ts
            FROM (
                SELECT r.* FROM read_json_auto({paths_sql_array}, records=true) AS t,
                     UNNEST(t.records) AS tbl(r)
            )
            GROUP BY metric_type
        """).fetchone()
        return {"metric_type": result[0], "total_records": result[1],
                "earliest_ts": str(result[2]), "latest_ts": str(result[3])}
    else:
        result = con.execute(f"""
            SELECT * FROM read_json_auto({paths_sql_array}, records=true)
        """).fetchall()
        return {"metric_type": metric_type, "silver_files": len(result)}


@app.get("/lineage/{object_key:path}")
def lineage_lookup(object_key: str):
    """Shows which bronze files a given derived (silver/gold) asset came from."""
    conn = sqlite3.connect(CATALOG_DB_PATH)
    rows = conn.execute(
        "SELECT source_object_key, transformation, created_at FROM lineage WHERE derived_object_key = ?",
        (object_key,),
    ).fetchall()
    conn.close()

    if not rows:
        raise HTTPException(404, f"No lineage found for {object_key}")

    return {
        "derived_object_key": object_key,
        "sources": [{"source": r[0], "transformation": r[1], "created_at": r[2]} for r in rows],
    }