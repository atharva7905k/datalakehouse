"""Exercise the real dashboard, its pinned Gold read and read-only storage scope."""
from contextlib import closing
from dataclasses import replace
from decimal import Decimal
import json
from pathlib import Path
import sys
from unittest.mock import patch

from botocore.exceptions import ClientError
import pyarrow as pa
from pyiceberg.table import Table
from streamlit.testing.v1 import AppTest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
from dashboard import metrics as m
from configs.storage import BRONZE_BUCKET, GOLD_BUCKET, SILVER_BUCKET
from ingestion.minio_client import s3_client

APP = str(ROOT / "dashboard/app.py")
SNAP = 2761326161700259977


def render(app):
    app.run(timeout=30)
    assert not app.exception, "Streamlit render failed"
    return {item.label: item.value for item in app.metric}


def amount(text):
    return Decimal(text.removeprefix("₹").replace(",", ""))


def check_filtered_charts(app, cards, view, expected_counts, previous):
    selected = set(app.multiselect[0].value)
    totals = m.summarize([r for r in view.rows if r["grain"] == "project" and r["project_id"] in selected])
    current = {}
    for node in app.get("vega_lite_chart"):
        proto = node.proto
        raw = proto.data.data
        table = pa.ipc.open_stream(raw).read_all()
        points = table.to_pylist()
        if "Stage" in table.column_names:
            name = "lifecycle"
            assert {p["Stage"]: p["Floors"] for p in points} == dict(zip(
                ("Planned", "Under construction", "Completed, unsold", "Sold"), expected_counts, strict=True))
            assert sum(p["Floors"] for p in points) == int(cards["Current floors"])
        else:
            sales = "Booked (₹ lakh)" in table.column_names
            name, axis, divisor = (("monthly_booked_sales", "Booked (₹ lakh)", 100000) if sales else
                                   ("monthly_booked_growth", "Growth (%)", 1))
            expected = {mo.strftime("%Y-%m"): None if obs.value is None else float(obs.value/divisor)
                        for (metric, mo), obs in totals.items() if metric == name}
            assert {p["Month"]: p[axis] for p in points} == expected
        # Streamlit 1.59.1 reuses a Vega view for an unchanged spec and skips a
        # data replacement when the column names, dimensions and byte count match.
        identity = (proto.spec, proto.id, tuple(table.column_names), len(table), len(raw))
        if name in previous and previous[name][0] == identity:
            assert previous[name][1] == points, f"{name}: changed values would leave stale browser marks"
        current[name] = identity, points
    assert "lifecycle" in current and "monthly_booked_sales" in current
    assert ("monthly_booked_growth" in current) == any(
        obs.value is not None for (metric, _), obs in totals.items() if metric == "monthly_booked_growth")
    return current


def reconcile(view):
    for city in (None, "Bengaluru", "Mumbai", "Pune"):
        grain = "overall" if city is None else "city"
        expected = {(r["metric"], r["month"]): r for r in view.rows if r["grain"] == grain and r["city"] == city}
        actual = m.summarize([r for r in view.rows if r["grain"] == "project" and (city is None or r["city"] == city)])
        assert actual.keys() == expected.keys()
        for k, obs in actual.items():
            ref = expected[k]
            assert (obs.value, obs.eligible, obs.missing) == (ref["value"], ref["eligible_count"], ref["missing_count"]), k
    print("PASS every overall and city rollup against published Gold, including monthly coverage and duration components")


def app_filters(view):
    app = AppTest.from_file(APP)
    with patch.object(m, "load_view", return_value=view) as reader:
        cards = render(app)
        assert amount(cards["Booked revenue"]) == Decimal("71187965.25")
        assert (cards["Projects"], cards["Current floors"], cards["Completed-unsold floors"]) == ("6", "17", "3")
        assert (cards["Construction progress"], cards["Sales conversion"]) == ("64.705882%", "72.727273%")
        assert (cards["Average construction time"], cards["Average time to sale"]) == ("74.73 days", "45.63 days")
        assert [amount(cards[k]) for k in ("Historical completion value", "Unsold pipeline", "Completed-unsold value")] == [
            Decimal("89943965.25"), Decimal("64740000"), Decimal("21372500")]
        months = app.dataframe[0].value.set_index("Month")
        assert len(months) == 36 and amount(months.loc["2024-07", "Booked sales"]) == 20604000
        assert months.loc["2024-07", "Growth"] == "6.250000%" and months.loc["2024-08", "Growth"] == "-100.000000%"
        assert months.iloc[-1]["Period"] == "Month to date" and months.iloc[-1]["Growth"] == "Unavailable"
        sales, growth, lifecycle = [pa.ipc.open_stream(chart.proto.data.data).read_all().to_pylist()
                                    for chart in app.get("vega_lite_chart")]
        overall = {(r["metric"], r["month"]): r for r in view.rows if r["grain"] == "overall"}
        for plotted, metric, axis, divisor in ((sales, "monthly_booked_sales", "Booked (₹ lakh)", 100000),
                                              (growth, "monthly_booked_growth", "Growth (%)", 1)):
            expected = {mo.strftime("%Y-%m"): row["value"] for (k, mo), row in overall.items() if k == metric}
            assert {p["Month"]: p[axis] for p in plotted} == {
                k: None if value is None else float(value/divisor) for k,value in expected.items()}
        assert {r["Stage"]: r["Floors"] for r in lifecycle} == {
            "Planned": 3, "Under construction": 3, "Completed, unsold": 3, "Sold": 8}
        previous = check_filtered_charts(app, cards, view, (3, 3, 3, 8), {})
        assert str(view.snapshot_id) in app.text[0].value and view.run_id in app.text[0].value
        for city, revenue, sold in (("Pune", "10660000", 2), ("Bengaluru", "32943549.25", 3),
                                    ("Mumbai", "27584416", 3), ("Pune", "10660000", 2)):
            app.selectbox[0].select(city)
            cards = render(app)
            assert amount(cards["Booked revenue"]) == Decimal(revenue)
            assert len(app.multiselect[0].options) == 2
            previous = check_filtered_charts(app, cards, view, (1, 1, 1, sold), previous)
        app.multiselect[0].set_value([2])
        cards = render(app)
        assert cards["Projects"] == "1" and cards["Current floors"] == "0" and amount(cards["Booked revenue"]) == 0
        assert cards["Construction progress"] == cards["Sales conversion"] == cards["Average time to sale"] == "Unavailable"
        previous = check_filtered_charts(app, cards, view, (0, 0, 0, 0), previous)
        app.multiselect[0].set_value([1])
        cards = render(app)
        previous = check_filtered_charts(app, cards, view, (1, 1, 1, 2), previous)
        app.multiselect[0].set_value([])
        assert not render(app) and app.info and not app.get("vega_lite_chart")
        app.selectbox[0].select("All cities")
        previous = check_filtered_charts(app, render(app), view, (3, 3, 3, 8), {})
        app.multiselect[0].set_value([1, 7])
        cards = render(app)
        check_filtered_charts(app, cards, view, (1, 1, 1, 3), previous)
        assert cards["Construction progress"] == "66.666667%" and cards["Sales conversion"] == "75.000000%"
        for metric, label in (("avg_construction_days", "Average construction time"), ("avg_completion_to_sale_days", "Average time to sale")):
            parts = [r for r in view.rows if r["project_id"] in (1, 7) and r["metric"] == metric]
            days = sum(r["numerator"] for r in parts) / (86400 * sum(r["denominator"] for r in parts))
            assert cards[label] == f"{days.quantize(Decimal('.01'), rounding='ROUND_HALF_UP'):.2f} days"
        assert reader.call_count == 1
    print("PASS KPI cards, all cities, dependent project filters, zero floors, empty selection and cross-city weighting")


def refresh_and_coverage(view):
    with patch.object(Table, "current_snapshot", lambda t: t.snapshot_by_id(7590026436981940168)):
        earlier = m.load_view()
    assert earlier.snapshot_id != view.snapshot_id and earlier.run_id != view.run_id
    app = AppTest.from_file(APP)
    with patch.object(m, "load_view", side_effect=[earlier, OSError("private diagnostic"), view]) as reader:
        render(app)
        app.selectbox[0].select("Pune")
        render(app)
        assert str(earlier.snapshot_id) in app.text[0].value and reader.call_count == 1
        app.button[0].click()
        render(app)
        assert str(earlier.snapshot_id) in app.text[0].value and app.warning
        assert "private diagnostic" not in app.warning[0].value
        app.button[0].click()
        render(app)
        assert str(view.snapshot_id) in app.text[0].value and not app.warning and reader.call_count == 3
    rows = [dict(r) for r in view.rows]
    row = next(r for r in rows if r["metric"] == "unsold_pipeline_value" and r["project_id"] == 1)
    row.update(value=None, missing_count=1)
    with patch.object(m, "load_view", return_value=replace(view, rows=rows)):
        app = AppTest.from_file(APP)
        assert render(app)["Unsold pipeline"] == "Unavailable"
        assert any("missing" in c.value for c in app.caption)
    with patch.object(m, "load_view", return_value=replace(view, rows=[])):
        app = AppTest.from_file(APP)
        assert not render(app) and app.info
    with patch.object(m, "load_view", side_effect=OSError("private diagnostic")):
        app = AppTest.from_file(APP)
        assert not render(app) and app.error and "private diagnostic" not in app.error[0].value
    print("PASS real two-snapshot refresh, preserved view on failure, missing-rate coverage and empty/unavailable states")


def access(view):
    directory = ROOT / ".local-postgres"
    cred = json.loads((directory / "dashboard-reader.json").read_text())
    assert all(json.loads(path.read_text())["accessKey"] != cred["accessKey"]
               for path in directory.glob("*.json") if path.name != "dashboard-reader.json")
    with closing(s3_client(cred["accessKey"], cred["secretKey"])) as s3:
        with closing(m.open_catalog(cred["accessKey"], cred["secretKey"], init_catalog_tables="false",
                     uri="sqlite:///"+m.ICEBERG_CATALOG_DB.resolve().as_uri()+"?mode=ro&uri=true",
                     **{"s3.region":"us-east-1"})) as cat:
            key = cat.load_table("construction_gold.metrics").metadata_location.split("/", 3)[3]
        for op in (lambda: s3.put_object(Bucket=GOLD_BUCKET, Key=key, Body=b"", IfNoneMatch="*"),
                   lambda: s3.list_objects_v2(Bucket=GOLD_BUCKET),
                   lambda: s3.head_object(Bucket=SILVER_BUCKET, Key=f"construction/runs/{view.run_id}/projects.parquet"),
                   lambda: s3.head_object(Bucket=BRONZE_BUCKET, Key="construction/buildco.construction.floors/0/0.json"),
                   lambda: s3.get_object(Bucket=GOLD_BUCKET, Key="gold/system_health/")):
            try:
                op()
            except ClientError as exc:
                assert exc.response["ResponseMetadata"]["HTTPStatusCode"] == 403
            else:
                raise AssertionError("Dashboard exceeded its read scope")
    print("PASS isolated service key, Gold read and denied writes, listings and out-of-prefix reads")


if __name__ == "__main__":
    current = m.load_view()
    assert current.snapshot_id == SNAP and len(current.rows) == 860
    reconcile(current)
    app_filters(current)
    refresh_and_coverage(current)
    access(current)
