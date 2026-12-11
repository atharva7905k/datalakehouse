"""Provision a MinIO access key using the existing protected local secret directory."""
import json
import os
from pathlib import Path
import subprocess
from urllib.parse import quote

from dotenv import dotenv_values

ROOT = Path(__file__).resolve().parents[1]
SECRET = ROOT / ".local-postgres/bronze-writer.json"


def provision(secret, name, policy):
    if secret.exists():
        data = json.loads(secret.read_text())
        if not (data.get("accessKey") and data.get("secretKey")):
            raise SystemExit("Existing credential file is incomplete")
        print(f"Existing {name} credentials retained")
        return
    creds = dotenv_values(ROOT / ".env")
    user = quote(creds["MINIO_ROOT_USER"], safe="")
    password = quote(creds["MINIO_ROOT_PASSWORD"], safe="")
    result = subprocess.run(
        ["docker", "exec", "-i", "-e", "MC_HOST_bronze", "lakehouse_minio", "mc",
         "--config-dir", "/tmp/construction-mc", "--json", "admin", "accesskey", "create",
         "--name", name, "--policy", "/dev/stdin", "bronze"],
        env={**os.environ, "MC_HOST_bronze": f"http://{user}:{password}@127.0.0.1:9000"},
        input=json.dumps(policy), text=True, capture_output=True, timeout=45)
    if result.returncode:
        raise SystemExit("MinIO declined credential provisioning")
    data = json.loads(result.stdout)
    with secret.open("x", encoding="utf8") as output:
        json.dump({k: data[k] for k in ("accessKey", "secretKey")}, output)
    print(f"{name} credentials saved to the protected local directory")


def main():
    bucket = "arn:aws:s3:::lakehouse-bronze"
    provision(SECRET, "construction-bronze-writer", {"Version": "2012-10-17", "Statement": [
        {"Effect": "Allow", "Action": ["s3:GetObject", "s3:PutObject"],
         "Resource": [bucket + "/construction/buildco.construction." + t + "/0/*"
                      for t in ("floors", "projects", "rate_cards")]},
        {"Effect": "Allow", "Action": ["s3:ListBucket"], "Resource": [bucket],
         "Condition": {"StringEquals": {"s3:prefix": "construction/"}}},
    ]})


if __name__ == "__main__":
    main()
