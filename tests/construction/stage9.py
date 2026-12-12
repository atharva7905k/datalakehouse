"""Read-only acceptance for the documented stage9-demo cut. Never runs the simulator."""
from contextlib import closing
from decimal import Decimal
from unittest.mock import patch

from kafka import KafkaAdminClient, KafkaConsumer
from pyiceberg.table import Table

import stage7
import stage8
from construction import gold as g, silver as s

OLD = 2761326161700259977
SALE = Decimal("959.11") * 7750
REVENUE = Decimal("71187965.25") + SALE


def evidence(view):
    store, catalog = g.clients()
    with closing(store), closing(catalog), closing(s.get_connection()) as db, closing(s.source()) as pg:
        s.source_token(pg)
        table = catalog.load_table(g.TABLE)
        assert table.current_snapshot().snapshot_id == view.snapshot_id
        assert table.current_snapshot().parent_snapshot_id == OLD
        runs = db.execute("SELECT run_id,gold_snapshot_id FROM cdc_runs ORDER BY reporting_at").fetchall()
        assert [snap for _, snap in runs] == [7590026436981940168, OLD, view.snapshot_id]
        for run, snap in runs:
            manifest, current = g.inputs(db, store, run)
            snapshot = table.snapshot_by_id(snap)
            assert snapshot.summary["silver-run-id"] == run
            assert snapshot.summary["silver-manifest-sha256"] == s.digest(s.canonical(manifest).encode())
            arr = table.scan(snapshot_id=snap).to_arrow()
            assert len(arr) == (946 if snap == view.snapshot_id else 860)
            assert set(arr["silver_run_id"].to_pylist()) == {run}
            if snap == OLD:
                previous = current
        assert run == view.run_id
        for name, arr in current.items():
            pk = s.PK[name]
            rows = arr.to_pylist()
            by_id = {r[pk]: r for r in rows}
            assert all(by_id.get(old[pk]) == old for old in previous[name].to_pylist()), name
            src = pg.execute(f"SELECT {','.join(s.FIELDS[name])} FROM construction.{name} ORDER BY {pk}").fetchall()
            assert [tuple(r.values()) for r in rows] == src, name
        assert pg.execute("""SELECT f.area_sqft,f.booked_rate_id,f.booked_inr,r.inr_per_sqft,
            (SELECT inr_per_sqft FROM construction.rate_cards WHERE city=p.city AND effective_from<=now()
             ORDER BY effective_from DESC LIMIT 1)
            FROM construction.floors f JOIN construction.projects p USING(project_id)
            JOIN construction.rate_cards r ON r.rate_id=f.booked_rate_id
            WHERE p.project_name='Sim stage9-demo 1' AND f.floor_number=1""").fetchall() == [
                (Decimal("959.11"), 26, SALE, 7750, 7950)]
        with closing(KafkaAdminClient(bootstrap_servers=s.b.BROKER)) as admin, closing(
            KafkaConsumer(bootstrap_servers=s.b.BROKER, group_id=s.b.GROUP, enable_auto_commit=False)) as observer, closing(
            KafkaConsumer(bootstrap_servers=s.b.BROKER, group_id=None, enable_auto_commit=False)) as reader, closing(
            s.b.storage()) as bronze:
            ids, ends, lsn = s.boundaries(admin, observer, db)
            assert ends == dict(zip(s.b.PARTS, (49, 7, 11)))
            history, inventory_hash = s.load_cut(bronze, db, reader, ids, ends, lsn)
            assert inventory_hash == manifest["inventory_sha256"]
        changes = {t: history[t][start:] for t, start in (("projects",6), ("floors",42), ("rate_cards",9))}
        expected = {"projects":[("c",9)], "rate_cards":[("c",26),("c",27)],
                    "floors":[("c",34),("u",34),("c",35),("u",34),("u",34),("d",35),("tombstone",35)]}
        assert {t:[(r["op"],r["entity_id"]) for r in rows] for t,rows in changes.items()} == expected
        assert len({r["tx_id"] for rows in changes.values() for r in rows if r["op"] != "tombstone"}) == 9
    print("PASS three Silver manifests and Iceberg snapshots, prior rows preserved, ten CDC records, nine transactions")


def dashboard_refresh(view):
    for selection in ("portfolio", "subset", "empty"):
        app = stage8.AppTest.from_file(stage8.APP)
        with patch.object(Table, "current_snapshot", lambda table: table.snapshot_by_id(OLD)):
            cards = stage8.render(app)
        assert stage8.amount(cards["Booked revenue"]) == REVENUE - SALE
        if selection != "portfolio":
            app.multiselect[0].set_value([3] if selection == "subset" else [])
        stage8.render(app)
        assert app.session_state["view"].snapshot_id == OLD
        app.button[0].click()
        cards = stage8.render(app)
        assert app.session_state["view"].snapshot_id == view.snapshot_id
        if selection == "portfolio":
            assert stage8.amount(cards["Booked revenue"]) == REVENUE
            assert (cards["Projects"], cards["Current floors"], cards["Construction progress"], cards["Sales conversion"]) == (
                "7", "18", "66.666667%", "75.000000%")
            stage8.check_filtered_charts(app, cards, view, (3,3,3,9), {})
        elif selection == "subset":
            assert app.multiselect[0].value == [3] and stage8.amount(cards["Booked revenue"]) == 16750000
        else:
            assert app.multiselect[0].value == [] and not cards
    print("PASS pinned old cut, explicit refresh, expanded portfolio, retained subset and empty selection")


if __name__ == "__main__":
    view = stage8.m.load_view()
    assert view.snapshot_id != OLD and len(view.rows) == 946
    evidence(view)
    stage7.reconcile(view.rows, view.reporting_at, counts=(7,18,11), sold_count=9, booked_total=REVENUE)
    stage8.reconcile(view)
    dashboard_refresh(view)
    stage8.access(view)
    print("Verified Silver", view.run_id, "Gold", view.snapshot_id)
