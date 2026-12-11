"""Shared storage locations, without loading administrator credentials."""
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
MINIO_ENDPOINT_URL = "http://127.0.0.1:9000"
BRONZE_BUCKET = "lakehouse-bronze"
SILVER_BUCKET = "lakehouse-silver"
GOLD_BUCKET = "lakehouse-gold"
CATALOG_DB_PATH = PROJECT_ROOT / "catalog" / "lakehouse_catalog.db"
