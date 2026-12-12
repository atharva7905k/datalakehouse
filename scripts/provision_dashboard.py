"""Provision the dashboard's read-only construction Gold identity."""
from provision_bronze import ROOT, provision

if __name__ == "__main__":
    provision(ROOT / ".local-postgres/dashboard-reader.json", "construction-dashboard-reader", {
        "Version": "2012-10-17", "Statement": [
            {"Effect": "Allow", "Action": ["s3:GetObject"],
             "Resource": ["arn:aws:s3:::lakehouse-gold/construction/metrics/*"]},
        ]})
