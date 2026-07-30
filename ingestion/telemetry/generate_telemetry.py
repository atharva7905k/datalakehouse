"""
generate_telemetry.py
Generates a synthetic batch of system-metrics telemetry (cpu, memory,
disk_io), writes it as JSON, uploads it to the MinIO bronze bucket,
and records the batch in the telemetry_batches catalog table.

Usage:
    python ingestion/telemetry/generate_telemetry.py <metric_type> <record_count>

Example:
    python ingestion/telemetry/generate_telemetry.py cpu 500
"""

import sys
import json
import random
import sqlite3
import tempfile
from pathlib import Path
from datetime import datetime, timedelta, timezone

sys.path.append(str(Path(__file__).parent.parent.parent))
from configs.settings import BRONZE_BUCKET, CATALOG_DB_PATH
from ingestion.minio_client import get_s3_client, ensure_buckets_exist

VALID_METRIC_TYPES = ("cpu", "memory", "disk_io")


def generate_records(metric_type: str, record_count: int, start_ts: datetime) -> list[dict]:
    """
    Produces `record_count` synthetic readings, one per second starting
    at start_ts. Value ranges are just plausible-looking, not modeling
    any real distribution -- fine for a pipeline demo, not for a
    forecasting exercise.
    """
    records = []
    for i in range(record_count):
        ts = start_ts + timedelta(seconds=i)
        if metric_type == "cpu":
            value = {"cpu_percent": round(random.uniform(5.0, 95.0), 2)}
        elif metric_type == "memory":
            value = {"memory_used_mb": random.randint(2000, 15000),
                      "memory_total_mb": 16384}
        else:  # disk_io
            value = {"read_bytes_per_sec": random.randint(0, 50_000_000),
                      "write_bytes_per_sec": random.randint(0, 20_000_000)}

        records.append({
            "timestamp": ts.isoformat(),
            "metric_type": metric_type,
            **value,
        })
    return records


def generate_and_ingest(metric_type: str, record_count: int) -> None:
    if metric_type not in VALID_METRIC_TYPES:
        print(f"Error: metric_type must be one of {VALID_METRIC_TYPES}")
        sys.exit(1)
    if record_count <= 0:
        print("Error: record_count must be positive")
        sys.exit(1)

    start_ts = datetime.now(timezone.utc)
    records = generate_records(metric_type, record_count, start_ts)
    end_ts = datetime.fromisoformat(records[-1]["timestamp"])

    batch = {
        "metric_type": metric_type,
        "batch_start_ts": start_ts.isoformat(),
        "batch_end_ts": end_ts.isoformat(),
        "record_count": record_count,
        "records": records,
    }

    # Write to a temp file first -- boto3's upload_file wants a real
    # file path, and this avoids holding the whole JSON string in
    # memory twice (once as dict, once as serialized bytes).
    with tempfile.NamedTemporaryFile(mode="w", suffix=".json", delete=False) as tmp:
        json.dump(batch, tmp, indent=2)
        tmp_path = Path(tmp.name)

    file_size = tmp_path.stat().st_size

    # Object key layout: bronze/telemetry/<metric_type>/<start_ts>.json
    # Partitioning by metric_type mirrors how you'll eventually query
    # this in the silver layer -- "give me all cpu batches" becomes a
    # prefix listing instead of a full scan.
    safe_ts = start_ts.strftime("%Y%m%dT%H%M%S%f")
    object_key = f"bronze/telemetry/{metric_type}/{safe_ts}.json"

    s3 = get_s3_client()
    ensure_buckets_exist(s3)

    print(f"Uploading {metric_type} batch ({record_count} records, {file_size} bytes)...")
    s3.upload_file(str(tmp_path), BRONZE_BUCKET, object_key)
    print(f"Uploaded to s3://{BRONZE_BUCKET}/{object_key}")

    tmp_path.unlink()  # clean up the temp file now that it's uploaded

    conn = sqlite3.connect(CATALOG_DB_PATH)
    try:
        conn.execute(
            """
            INSERT INTO telemetry_batches
                (minio_bucket, minio_object_key, data_layer, metric_type,
                 record_count, batch_start_ts, batch_end_ts, file_size_bytes)
            VALUES (?, ?, 'bronze', ?, ?, ?, ?, ?)
            """,
            (
                BRONZE_BUCKET, object_key, metric_type,
                record_count, start_ts.isoformat(), end_ts.isoformat(), file_size,
            ),
        )
        conn.commit()
        print("Catalog row inserted.")
    except sqlite3.IntegrityError as e:
        print(f"Catalog insert skipped (likely duplicate object key): {e}")
    finally:
        conn.close()


if __name__ == "__main__":
    if len(sys.argv) != 3:
        print("Usage: python ingestion/telemetry/generate_telemetry.py <metric_type> <record_count>")
        print(f"  metric_type must be one of: {VALID_METRIC_TYPES}")
        sys.exit(1)
    generate_and_ingest(sys.argv[1], int(sys.argv[2]))