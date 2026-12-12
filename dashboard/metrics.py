"""Read one published Gold snapshot and combine disjoint project metrics."""
from collections import defaultdict
from contextlib import closing
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal, ROUND_HALF_UP, localcontext
import json
from zoneinfo import ZoneInfo

from configs.storage import PROJECT_ROOT
from iceberg.setup_iceberg import ICEBERG_CATALOG_DB, open_catalog

IST = ZoneInfo("Asia/Kolkata")


@dataclass
class View:
    snapshot_id: int
    run_id: str
    reporting_at: datetime
    rows: list


def load_view():
    cred = json.loads((PROJECT_ROOT / ".local-postgres/dashboard-reader.json").read_text())
    uri = "sqlite:///" + ICEBERG_CATALOG_DB.resolve().as_uri() + "?mode=ro&uri=true"
    with closing(open_catalog(cred["accessKey"], cred["secretKey"], uri=uri,
                              init_catalog_tables="false", **{"s3.region": "us-east-1"})) as catalog:
        table = catalog.load_table("construction_gold.metrics")
        snap = table.current_snapshot()
        if snap is None:
            raise ValueError("No published snapshot")
        run = snap.summary["silver-run-id"]
        at = datetime.fromisoformat(snap.summary["reporting-at"])
        rows = table.scan(snapshot_id=snap.snapshot_id).to_arrow().to_pylist()
        if not run or at.utcoffset() is None or any(r["silver_run_id"] != run or r["reporting_at"] != at for r in rows):
            raise ValueError("Inconsistent Gold lineage")
        return View(snap.snapshot_id, run, at, rows)


@dataclass(frozen=True)
class Metric:
    value: Decimal | None
    eligible: int
    missing: int


def summarize(rows):
    """Use project rows or a single overall grain. The caller selects one grain."""
    groups = defaultdict(list)
    for row in rows:
        groups[row["metric"], row["month"]].append(row)
    result = {}
    with localcontext() as ctx:
        ctx.prec = 60
        for key, group in groups.items():
            metric, _ = key
            unit = group[0]["unit"]
            eligible = sum(r["eligible_count"] for r in group)
            missing = sum(r["missing_count"] for r in group)
            n = sum(r["numerator"] for r in group)
            value = n
            if unit in ("days", "percent"):
                d = sum(r["denominator"] for r in group) if all(r["denominator"] is not None for r in group) else None
                value = None
                if d:
                    if unit == "days":
                        value = n / (86400 * d)
                    elif metric == "monthly_booked_growth":
                        if all(r["is_closed"] for r in group) and not missing:
                            value = 100 * (n-d) / d
                    else:
                        value = 100 * n / d
                if value is not None:
                    value = value.quantize(Decimal(".000001"), rounding=ROUND_HALF_UP)
            elif missing:
                value = None
            result[key] = Metric(value, eligible, missing)
    return result
