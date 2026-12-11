"""
minio_client.py
Shared boto3 S3 client configured to talk to our local MinIO instance,
plus a helper to ensure the medallion-layer buckets exist.
"""

import boto3
from botocore.client import Config
import sys
from pathlib import Path

sys.path.append(str(Path(__file__).parent.parent))
from configs.storage import MINIO_ENDPOINT_URL, BRONZE_BUCKET, SILVER_BUCKET, GOLD_BUCKET


def get_s3_client():
    from configs.settings import MINIO_ACCESS_KEY, MINIO_SECRET_KEY
    return s3_client(MINIO_ACCESS_KEY, MINIO_SECRET_KEY)


def s3_client(access_key, secret_key, endpoint=MINIO_ENDPOINT_URL):
    """
    Returns a boto3 S3 client pointed at local MinIO instead of AWS.
    signature_version 's3v4' matches what MinIO expects; addressing_style
    'path' (bucket-in-path, e.g. /bucket/key) is required for MinIO --
    AWS's newer virtual-hosted style (bucket.s3.amazonaws.com) doesn't
    apply to a local single-host setup.
    """
    return boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=access_key,
        aws_secret_access_key=secret_key,
        config=Config(signature_version="s3v4", s3={"addressing_style": "path"}),
        region_name="us-east-1",  # MinIO ignores region, but boto3 requires a value
    )


def ensure_buckets_exist(s3_client):
    """
    Creates the bronze/silver/gold buckets if they don't already exist.
    Idempotent -- safe to call every time a script runs.
    """
    existing = {b["Name"] for b in s3_client.list_buckets()["Buckets"]}
    for bucket in (BRONZE_BUCKET, SILVER_BUCKET, GOLD_BUCKET):
        if bucket not in existing:
            s3_client.create_bucket(Bucket=bucket)
            print(f"Created bucket: {bucket}")
        else:
            print(f"Bucket already exists: {bucket}")


if __name__ == "__main__":
    client = get_s3_client()
    ensure_buckets_exist(client)
