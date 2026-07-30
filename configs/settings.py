"""
settings.py
Centralized configuration, loaded from .env. No credentials or
connection details are ever hardcoded in ingestion scripts -- they
all import from here.
"""

import os
from pathlib import Path
from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).parent.parent
load_dotenv(PROJECT_ROOT / ".env")

MINIO_ENDPOINT_URL = "http://127.0.0.1:9000"   # localhost-only, matches our compose port binding
MINIO_ACCESS_KEY = os.environ["MINIO_ROOT_USER"]
MINIO_SECRET_KEY = os.environ["MINIO_ROOT_PASSWORD"]

BRONZE_BUCKET = "lakehouse-bronze"
SILVER_BUCKET = "lakehouse-silver"
GOLD_BUCKET = "lakehouse-gold"

CATALOG_DB_PATH = PROJECT_ROOT / "catalog" / "lakehouse_catalog.db"