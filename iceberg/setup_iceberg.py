"""
setup_iceberg.py
Creates a PyIceberg catalog (SQLite-backed, separate from our app
catalog) pointed at MinIO, and materializes the gold-layer system
health summary as a real Iceberg table.
"""

import sys
import json
from pathlib import Path
import pyarrow as pa
from pyiceberg.catalog.sql import SqlCatalog

sys.path.append(str(Path(__file__).parent.parent))
from configs.storage import MINIO_ENDPOINT_URL, GOLD_BUCKET
from ingestion.minio_client import get_s3_client

ICEBERG_CATALOG_DB = Path(__file__).parent / "iceberg_catalog.db"
WAREHOUSE_PATH = f"s3://{GOLD_BUCKET}/iceberg_warehouse"


def get_catalog() -> SqlCatalog:
    from configs.settings import MINIO_ACCESS_KEY, MINIO_SECRET_KEY
    return open_catalog(MINIO_ACCESS_KEY, MINIO_SECRET_KEY)


def open_catalog(access_key, secret_key, **io_properties) -> SqlCatalog:
    return SqlCatalog(
        "lakehouse",
        **{
            "uri": f"sqlite:///{ICEBERG_CATALOG_DB}",
            "warehouse": WAREHOUSE_PATH,
            "s3.endpoint": MINIO_ENDPOINT_URL,
            "s3.access-key-id": access_key,
            "s3.secret-access-key": secret_key,
            "s3.path-style-access": "true",
            **io_properties,
        },
    )


def load_latest_gold_summary() -> dict:
    """Pulls the most recent gold JSON straight from MinIO."""
    s3 = get_s3_client()
    objects = s3.list_objects_v2(Bucket=GOLD_BUCKET, Prefix="gold/system_health/")
    if "Contents" not in objects:
        raise RuntimeError("No gold summaries found -- run transform_to_gold.py first.")
    latest = max(objects["Contents"], key=lambda o: o["LastModified"])
    obj = s3.get_object(Bucket=GOLD_BUCKET, Key=latest["Key"])
    return json.loads(obj["Body"].read())


def main():
    catalog = get_catalog()
    catalog.create_namespace_if_not_exists("lakehouse_gold")

    payload = load_latest_gold_summary()
    rows = [
        {"metric_type": m, "min_value": v["min"], "max_value": v["max"], "avg_value": v["avg"],
         "generated_at": payload["generated_at"]}
        for m, v in payload["metrics"].items()
    ]

    table_arrow = pa.Table.from_pylist(rows)
    table_id = "lakehouse_gold.system_health"

    if catalog.table_exists(table_id):
        table = catalog.load_table(table_id)
        table.append(table_arrow)
        print(f"Appended {len(rows)} row(s) to existing Iceberg table {table_id}")
    else:
        table = catalog.create_table(table_id, schema=table_arrow.schema)
        table.append(table_arrow)
        print(f"Created Iceberg table {table_id} with {len(rows)} row(s)")

    print("\nCurrent table contents:")
    print(table.scan().to_pandas())


if __name__ == "__main__":
    main()
