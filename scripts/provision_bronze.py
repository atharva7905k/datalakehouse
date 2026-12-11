"""Provision a MinIO access key using the existing protected local secret directory."""
import json
import os
from pathlib import Path
import subprocess
from urllib.parse import quote

from dotenv import dotenv_values

ROOT = Path(__file__).resolve().parents[1]
SECRET = ROOT / ".local-postgres/bronze-writer.json"


def main():
    if SECRET.exists():
        data = json.loads(SECRET.read_text())
        if not (data.get("accessKey") and data.get("secretKey")):
            raise SystemExit("Existing Bronze credential file is incomplete")
        print("Existing Bronze credentials retained")
        return
    creds = dotenv_values(ROOT / ".env")
    user = quote(creds["MINIO_ROOT_USER"], safe="")
    password = quote(creds["MINIO_ROOT_PASSWORD"], safe="")
    bucket = "arn:aws:s3:::lakehouse-bronze"
    policy = {"Version": "2012-10-17", "Statement": [
        {"Effect": "Allow", "Action": ["s3:GetObject", "s3:PutObject"],
         "Resource": [bucket + "/construction/buildco.construction." + t + "/0/*"
                      for t in ("floors", "projects", "rate_cards")]},
        {"Effect": "Allow", "Action": ["s3:ListBucket"], "Resource": [bucket],
         "Condition": {"StringEquals": {"s3:prefix": "construction/"}}},
    ]}
    result = subprocess.run(
        ["docker", "exec", "-i", "-e", "MC_HOST_bronze", "lakehouse_minio", "mc",
         "--config-dir", "/tmp/construction-mc", "--json", "admin", "accesskey", "create",
         "--name", "construction-bronze-writer", "--policy", "/dev/stdin", "bronze"],
        env={**os.environ, "MC_HOST_bronze": f"http://{user}:{password}@127.0.0.1:9000"},
        input=json.dumps(policy), text=True, capture_output=True, timeout=45)
    if result.returncode:
        raise SystemExit("MinIO declined Bronze credential provisioning; no credentials printed")
    data = json.loads(result.stdout)
    with SECRET.open("x", encoding="utf8") as output:
        json.dump({k: data[k] for k in ("accessKey", "secretKey")}, output)
    print("Bronze writer credentials saved to the protected local directory")


if __name__ == "__main__":
    main()
