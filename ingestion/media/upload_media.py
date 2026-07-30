"""
upload_media.py
Uploads a local media file to the MinIO bronze bucket and records
a corresponding row in the media_assets catalog table.

Usage:
    python ingestion/media/upload_media.py <path-to-local-file>
"""

import sys
import hashlib
import sqlite3
from pathlib import Path

sys.path.append(str(Path(__file__).parent.parent.parent))
from configs.settings import BRONZE_BUCKET, CATALOG_DB_PATH
from ingestion.minio_client import get_s3_client, ensure_buckets_exist


def compute_sha256(file_path: Path) -> str:
    """
    Streams the file in chunks rather than loading it all into memory --
    matters once you're ingesting video files, not just small images.
    """
    sha256 = hashlib.sha256()
    with open(file_path, "rb") as f:
        for chunk in iter(lambda: f.read(8192), b""):
            sha256.update(chunk)
    return sha256.hexdigest()


def guess_file_type(file_path: Path) -> str:
    """
    Minimal content-type guesser. Good enough for a CV project; a
    production system would use python-magic to sniff actual bytes
    instead of trusting the extension.
    """
    ext = file_path.suffix.lower()
    mapping = {
        ".jpg": "image/jpeg", ".jpeg": "image/jpeg", ".png": "image/png",
        ".gif": "image/gif", ".mp4": "video/mp4", ".mov": "video/quicktime",
        ".webp": "image/webp",
    }
    return mapping.get(ext, "application/octet-stream")


def upload_and_catalog(local_path: str) -> None:
    file_path = Path(local_path)
    if not file_path.is_file():
        print(f"Error: file not found: {file_path}")
        sys.exit(1)

    s3 = get_s3_client()
    ensure_buckets_exist(s3)

    checksum = compute_sha256(file_path)
    file_size = file_path.stat().st_size
    file_type = guess_file_type(file_path)

    # Object key layout: bronze/<sha256>/<original_filename>
    # Prefixing with the checksum avoids collisions if two files
    # happen to share a filename, and doubles as a cheap dedup signal
    # -- same hash showing up twice means you're re-ingesting the
    # same bytes.
    object_key = f"bronze/{checksum}/{file_path.name}"

    print(f"Uploading {file_path.name} ({file_size} bytes)...")
    s3.upload_file(str(file_path), BRONZE_BUCKET, object_key)
    print(f"Uploaded to s3://{BRONZE_BUCKET}/{object_key}")

    conn = sqlite3.connect(CATALOG_DB_PATH)
    try:
        conn.execute(
            """
            INSERT INTO media_assets
                (original_filename, minio_bucket, minio_object_key,
                 data_layer, file_type, file_size_bytes,
                 checksum_sha256, source_path)
            VALUES (?, ?, ?, 'bronze', ?, ?, ?, ?)
            """,
            (
                file_path.name, BRONZE_BUCKET, object_key,
                file_type, file_size, checksum, str(file_path.resolve()),
            ),
        )
        conn.commit()
        print("Catalog row inserted.")
    except sqlite3.IntegrityError as e:
        # Most likely cause: minio_object_key UNIQUE constraint hit --
        # meaning this exact file (same checksum, same filename) was
        # already ingested before.
        print(f"Catalog insert skipped (likely duplicate): {e}")
    finally:
        conn.close()


if __name__ == "__main__":
    if len(sys.argv) != 2:
        print("Usage: python ingestion/media/upload_media.py <path-to-local-file>")
        sys.exit(1)
    upload_and_catalog(sys.argv[1])