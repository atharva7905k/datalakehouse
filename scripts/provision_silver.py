"""Provision read-only Bronze access and immutable-write workflow access to Silver."""
from provision_bronze import ROOT, provision

if __name__ == "__main__":
    bronze = "arn:aws:s3:::lakehouse-bronze"
    provision(ROOT / ".local-postgres/silver-writer.json", "construction-silver-writer", {
        "Version": "2012-10-17", "Statement": [
            {"Effect": "Allow", "Action": ["s3:GetObject"], "Resource": [
                bronze + "/construction/buildco.construction." + t + "/0/*"
                for t in ("floors", "projects", "rate_cards")]},
            {"Effect": "Allow", "Action": ["s3:ListBucket"], "Resource": [bronze],
             "Condition": {"StringEquals": {"s3:prefix": "construction/"}}},
            {"Effect": "Allow", "Action": ["s3:GetObject", "s3:PutObject"],
             "Resource": ["arn:aws:s3:::lakehouse-silver/construction/runs/*"]},
        ]})
