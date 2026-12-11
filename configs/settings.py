"""
settings.py
Centralized configuration, loaded from .env. No credentials or
connection details are ever hardcoded in ingestion scripts -- they
all import from here.
"""

import os
from dotenv import load_dotenv
from configs.storage import (
    PROJECT_ROOT, MINIO_ENDPOINT_URL, BRONZE_BUCKET, SILVER_BUCKET, GOLD_BUCKET, CATALOG_DB_PATH,
)

load_dotenv(PROJECT_ROOT / ".env")

MINIO_ACCESS_KEY = os.environ["MINIO_ROOT_USER"]
MINIO_SECRET_KEY = os.environ["MINIO_ROOT_PASSWORD"]
