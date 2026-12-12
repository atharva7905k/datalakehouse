"""Local Streamlit dashboard for the published construction Gold snapshot."""
from datetime import datetime
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path
import sys

import streamlit as st

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from dashboard.metrics import IST, load_view, summarize

st.set_page_config(page_title="Construction intelligence", page_icon="🏗️", layout="wide")


def inr(value):
    if value is None:
        return "Unavailable"
    whole, fraction = f"{abs(value):.2f}".split(".")
    prefix, tail = whole[:-3], whole[-3:]
    pairs = []
    while prefix:
        pairs.insert(0, prefix[-2:])
        prefix = prefix[:-2]
    return ("−" if value < 0 else "") + "₹" + ",".join([*pairs, tail]) + "." + fraction


def formatted(value, unit):
    if unit == "INR":
        return inr(value)
    if value is None:
        return "Unavailable"
    if unit == "percent":
        return f"{value:.6f}%"
    if unit == "days":
        return f"{value.quantize(Decimal('.01'), rounding=ROUND_HALF_UP):,.2f} days"
    return f"{int(value):,}"


def timeline(data, growth, chart_scope):
    y = "Growth (%)" if growth else "Booked (₹ lakh)"
    points = [{"Month": r["Month"], y: r[y], "Amount": r["Booked sales"], "Growth": r["Growth"],
               "Period": r["Period"]} for r in data]
    chart = {"usermeta": chart_scope, "height": 210, "mark": ({"type": "point", "filled": True, "size": 85, "color": "#B05A27"} if growth
                                    else {"type": "bar", "color": "#176B65", "cornerRadiusTopLeft": 3,
                                          "cornerRadiusTopRight": 3}),
             "encoding": {"x": {"field": "Month", "type": "ordinal", "title": None,
                                "axis": {"labelAngle": -45, "labelOverlap": True}},
                          "y": {"field": y, "type": "quantitative", "title": y},
                          "tooltip": [{"field": k, "type": "nominal"} for k in ("Month", "Amount", "Growth", "Period")]}}
    st.vega_lite_chart(data=points, spec=chart, width="stretch")


def main():
    st.title("Construction intelligence")
    st.sidebar.header("Portfolio filters")
    refresh = st.sidebar.button("Refresh snapshot", icon=":material/refresh:", width="stretch")
    previous_view = st.session_state.get("view") if refresh else None
    if "view" not in st.session_state or refresh:
        try:
            st.session_state.view = load_view()
            st.session_state.refresh_failed = False
        except Exception:
            st.session_state.refresh_failed = True
    if "view" not in st.session_state:
        st.error("Published Gold data is unavailable. Use Refresh snapshot to retry.")
        return
    view = st.session_state.view
    if st.session_state.refresh_failed:
        st.warning("Refresh failed. Showing the last successfully loaded snapshot.")
    at = view.reporting_at.astimezone(IST)
    st.caption("Reporting cut · " + at.strftime("%d %b %Y, %H:%M:%S IST"))
    if at.date() < datetime.now(IST).date():
        st.sidebar.caption(f"Historical cut · {at:%d %b %Y}. Refresh checks the latest published snapshot.")
    else:
        st.sidebar.caption("Refresh checks the latest published snapshot.")
    with st.expander("Snapshot details"):
        st.text(f"Iceberg snapshot   {view.snapshot_id}\nSilver run         {view.run_id}\n"
                f"Gold table         construction_gold.metrics\nPublished rows     {len(view.rows):,}")

    projects = {r["project_id"]: (r["city"], r["project_name"]) for r in view.rows
                if r["metric"] == "projects" and r["grain"] == "project"}
    cities = sorted({c for c, _ in projects.values()})
    city = st.sidebar.selectbox("City", ["All cities", *cities])
    options = sorted((pid for pid, (c, _) in projects.items() if city == "All cities" or c == city),
                     key=projects.get)
    def project_label(pid):
        project_city, name = projects[pid]
        return f"{name} · {project_city}" if city == "All cities" else name

    default_projects = options
    if previous_view and previous_view.snapshot_id != view.snapshot_id:
        old_ids = {r["project_id"] for r in previous_view.rows if r["metric"] == "projects"
                   and r["grain"] == "project" and (city == "All cities" or r["city"] == city)}
        old_selection = set(st.session_state.get(f"projects-{city}-{previous_view.snapshot_id}", old_ids))
        if old_selection != old_ids:
            default_projects = [pid for pid in options if pid in old_selection]
    selected = st.sidebar.multiselect("Projects", options, default=default_projects, format_func=project_label,
                                      key=f"projects-{city}-{view.snapshot_id}", placeholder="Choose projects")
    st.sidebar.caption(f"{len(selected)} of {len(options)} projects selected")
    if not selected and projects:
        st.info("Choose one or more projects to see portfolio metrics.")
        return
    rows = [r for r in view.rows if r["grain"] == "project" and r["project_id"] in selected]
    if not projects:
        st.info("This snapshot contains no projects.")
        rows = [r for r in view.rows if r["grain"] == "overall"]
    if not rows:
        return
    metrics = summarize(rows)
    # Streamlit 1.59.1 can reuse old Vega data for equal-sized Arrow payloads.
    # Change the view spec whenever its pinned snapshot or project selection changes.
    chart_scope = {"snapshot": str(view.snapshot_id), "projects": sorted(selected)}

    def card(col, label, name, unit, help_text):
        datum = metrics[name, None]
        if unit == "days":
            help_text += f" Valid observations: {datum.eligible-datum.missing} of {datum.eligible}."
        col.metric(label, formatted(datum.value, unit), border=True, help=help_text)
        if datum.missing:
            col.caption(f"{datum.missing} of {datum.eligible} eligible observations missing.")

    st.subheader("Portfolio overview")
    a, b, c = st.columns([1.3, 1, 1])
    card(a, "Booked revenue", "booked_sales_value", "INR", "Immutable sale amounts, booked once per sold floor.")
    card(b, "Construction progress", "construction_progress", "percent", "Completed and sold floors divided by all current floors.")
    card(c, "Sales conversion", "sales_conversion", "percent", "Sold floors divided by completed and sold floors.")
    a, b, c = st.columns(3)
    card(a, "Projects", "projects", "count", "Includes projects with zero floors.")
    card(b, "Current floors", "floors", "count", "All current lifecycle states.")
    card(c, "Completed-unsold floors", "completed", "count", "Completed floors awaiting sale.")
    if metrics["floors", None].value == 0:
        st.info("These projects have no current floors. Progress, conversion and durations are unavailable.")

    st.subheader("Sales by reporting month")
    labels = {r["month"]: r["is_closed"] for r in rows if r["month"] is not None}
    monthly = []
    for mo, closed in sorted(labels.items()):
        sales = metrics["monthly_booked_sales", mo]
        growth = metrics["monthly_booked_growth", mo]
        monthly.append({"Month": mo.strftime("%Y-%m"), "Booked sales": inr(sales.value),
                        "Growth": formatted(growth.value, "percent"), "Period": "Closed" if closed else "Month to date",
                        "Missing sales": sales.missing, "Missing in growth periods": growth.missing,
                        "Booked (₹ lakh)": None if sales.value is None else float(sales.value / 100000),
                        "Growth (%)": None if growth.value is None else float(growth.value)})
    sales_tab, growth_tab, table_tab = st.tabs(["Booked sales", "Closed-month growth", "Monthly figures"])
    with sales_tab:
        timeline(monthly, False, chart_scope)
    with growth_tab:
        if any(r["Growth (%)"] is not None for r in monthly):
            timeline(monthly, True, chart_scope)
        else:
            st.info("No closed-month growth observations for this selection.")
        st.caption("Growth requires two consecutive closed IST months with complete coverage and positive prior sales.")
    with table_tab:
        st.dataframe([{k: v for k, v in r.items() if k not in ("Booked (₹ lakh)", "Growth (%)")} for r in monthly],
                     hide_index=True, width="stretch")

    st.subheader("Construction and inventory")
    stages = [("Planned", "planned"), ("Under construction", "under_construction"),
              ("Completed, unsold", "completed"), ("Sold", "sold")]
    chart_col, duration_col = st.columns([1.5, 1])
    with chart_col:
        with st.container(border=True):
            st.markdown("**Floor lifecycle**")
            lifecycle = [{"Stage": label, "Floors": int(metrics[name, None].value)} for label, name in stages]
            axis = {"field": "Stage", "type": "nominal", "sort": [s for s, _ in stages],
                    "axis": {"title": None, "labelLimit": 170}}
            st.vega_lite_chart(data=lifecycle, spec={"usermeta": chart_scope, "height": 180, "encoding": {"y": axis,
                "x": {"field": "Floors", "type": "quantitative", "axis": {"tickMinStep": 1}, "scale": {"nice": True}}},
                "layer": [{"mark": {"type": "bar", "height": 18, "color": "#337888"}},
                          {"mark": {"type": "text", "align": "left", "dx": 5},
                           "encoding": {"text": {"field": "Floors", "type": "quantitative"}}}]}, width="stretch")
    card(duration_col, "Average construction time", "avg_construction_days", "days", "Elapsed days from start to completion, weighted by valid floor observations.")
    card(duration_col, "Average time to sale", "avg_completion_to_sale_days", "days", "Elapsed days from completion to sale, weighted by valid sold-floor observations.")
    st.subheader("Property valuations")
    a, b, c = st.columns(3)
    card(a, "Historical completion value", "completed_construction_value", "INR", "Completed and sold floors at each completion date’s city rate.")
    card(b, "Unsold pipeline", "unsold_pipeline_value", "INR", "All unsold floors at the reporting cut’s city rate.")
    card(c, "Completed-unsold value", "completed_unsold_value", "INR", "The completed portion of the unsold pipeline, valued at the reporting cut.")


main()
