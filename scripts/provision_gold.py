"""Provision access to published construction Silver and the single Gold table."""
from provision_bronze import ROOT, provision

if __name__ == "__main__":
    provision(ROOT / ".local-postgres/gold-publisher.json", "construction-gold-publisher", {
        "Version": "2012-10-17", "Statement": [
            {"Effect": "Allow", "Action": ["s3:GetObject"],
             "Resource": ["arn:aws:s3:::lakehouse-silver/construction/runs/*"]},
            {"Effect": "Allow", "Action": ["s3:GetObject", "s3:PutObject", "s3:AbortMultipartUpload"],
             "Resource": ["arn:aws:s3:::lakehouse-gold/construction/metrics/*"]},
            {"Effect": "Allow", "Action": ["s3:ListBucket"], "Resource": ["arn:aws:s3:::lakehouse-gold"],
             "Condition": {"StringLike": {"s3:prefix": "construction/metrics/metadata/*"}}},
        ]})
