"""
download_media.py
Looks up a media asset in the SQLite catalog and downloads it from
MinIO back to a local path. Read-only counterpart to upload_media.py.

Usage:
    python ingestion/media/download_media.py <asset_id> [output_path]
    python ingestion/media/download_media.py --filename <original_filename> [output_path]
"""

import sys
import sqlite3
from pathlib import Path

sys.path.append(str(Path(__file__).parent.parent.parent))
from configs.settings import CATALOG_DB_PATH
from ingestion.minio_client import get_s3_client


def find_asset(asset_id: int | None = None, filename: str | None = None) -> tuple | None:
    """
    Looks up one media_assets row by asset_id or original_filename.
    If multiple rows match a filename (re-uploaded file, different
    checksum), returns the most recently ingested one.
    """
    conn = sqlite3.connect(CATALOG_DB_PATH)
    try:
        if asset_id is not None:
            row = conn.execute(
                "SELECT asset_id, original_filename, minio_bucket, minio_object_key, checksum_sha256 "
                "FROM media_assets WHERE asset_id = ?",
                (asset_id,),
            ).fetchone()
        else:
            row = conn.execute(
                "SELECT asset_id, original_filename, minio_bucket, minio_object_key, checksum_sha256 "
                "FROM media_assets WHERE original_filename = ? ORDER BY ingested_at DESC LIMIT 1",
                (filename,),
            ).fetchone()
        return row
    finally:
        conn.close()


def download_asset(asset_id: int | None = None, filename: str | None = None, output_path: str | None = None) -> None:
    row = find_asset(asset_id=asset_id, filename=filename)
    if row is None:
        identifier = f"asset_id={asset_id}" if asset_id is not None else f"filename={filename}"
        print(f"No catalog entry found for {identifier}")
        sys.exit(1)

    found_id, original_filename, bucket, object_key, checksum = row

    # Default download target: current directory, original filename.
    # Explicit output_path lets you avoid overwriting a local file of
    # the same name.
    dest = Path(output_path) if output_path else Path(original_filename)

    print(f"Found asset_id={found_id}: {original_filename} (s3://{bucket}/{object_key})")
    print(f"Downloading to {dest.resolve()}...")

    s3 = get_s3_client()
    s3.download_file(bucket, object_key, str(dest))

    print(f"Downloaded. Recorded checksum was {checksum}.")
    print("Verify integrity if needed with: "
          "python -c \"import hashlib; print(hashlib.sha256(open(r'%s','rb').read()).hexdigest())\"" % dest.resolve())


if __name__ == "__main__":
    args = sys.argv[1:]
    if not args:
        print("Usage:")
        print("  python ingestion/media/download_media.py <asset_id> [output_path]")
        print("  python ingestion/media/download_media.py --filename <original_filename> [output_path]")
        sys.exit(1)

    if args[0] == "--filename":
        if len(args) < 2:
            print("Error: --filename requires a filename argument")
            sys.exit(1)
        fname = args[1]
        out = args[2] if len(args) > 2 else None
        download_asset(filename=fname, output_path=out)
    else:
        aid = int(args[0])
        out = args[1] if len(args) > 1 else None
        download_asset(asset_id=aid, output_path=out)