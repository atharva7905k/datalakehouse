"""Manually generate synthetic activity in the local construction database."""
import argparse
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
import json
import math
from pathlib import Path
import random
import re
import signal
import sys
import threading

import psycopg
from psycopg.rows import dict_row

ROOT = Path(__file__).resolve().parents[1]
CITIES = ("Bengaluru", "Mumbai", "Pune")
SQL = {
    "project": """INSERT INTO construction.projects(project_name, city, created_at)
                  VALUES (%(name)s, %(city)s, %(at)s)""",
    "floor": """INSERT INTO construction.floors(project_id, floor_number, area_sqft, created_at)
                VALUES (%(project_id)s, %(number)s, %(area)s, %(at)s)""",
    "rate": """INSERT INTO construction.rate_cards(city, inr_per_sqft, effective_from)
               VALUES (%(city)s, %(price)s, %(at)s)""",
    "start": """UPDATE construction.floors SET status='under_construction', construction_started_at=%(at)s
                WHERE floor_id=%(floor_id)s AND status='planned'""",
    "complete": """UPDATE construction.floors SET status='completed', completed_at=%(at)s
                   WHERE floor_id=%(floor_id)s AND status='under_construction'""",
    "sell": """UPDATE construction.floors SET status='sold', sold_at=%(at)s
               WHERE floor_id=%(floor_id)s AND status='completed'""",
    "cancel": """DELETE FROM construction.floors WHERE floor_id=%(floor_id)s
                 AND status IN ('planned','under_construction')""",
}


def timestamp(value):
    try:
        result = datetime.fromisoformat(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("Use an ISO 8601 timestamp") from exc
    if result.utcoffset() is None:
        raise argparse.ArgumentTypeError("Include a UTC offset or Z")
    return result


def positive_decimal(value):
    try:
        number = Decimal(value)
    except InvalidOperation:
        number = None
    if number is None or not number.is_finite() or number <= 0:
        raise argparse.ArgumentTypeError("Use a positive decimal number")
    return number


def plan(run, seed, count, start):
    """Use symbolic references until PostgreSQL allocates the real IDs."""
    rng = random.Random(seed)
    cities = list(CITIES)
    rng.shuffle(cities)
    at = start
    events = []
    for group in range((count + 8) // 9):
        city = cities[group % len(cities)]
        price = rng.randrange(4500, 11501, 25)
        sale_area = Decimal(rng.randint(65000, 260000)) / 100
        other_area = Decimal(rng.randint(65000, 260000)) / 100
        cycle = [
            ("project", "project_id", {"name": f"Sim {run} {group+1}", "city": city}),
            ("rate", None, {"city": city, "price": price}),
            ("floor", "sale_floor", {"project_id": "project_id", "number": 1, "area": sale_area}),
            ("start", None, {"floor_id": "sale_floor"}),
            ("floor", "cancel_floor", {"project_id": "project_id", "number": 2, "area": other_area}),
            ("complete", None, {"floor_id": "sale_floor"}),
            ("sell", None, {"floor_id": "sale_floor"}),
            ("rate", None, {"city": city, "price": price + rng.randrange(25, 301, 25)}),
            ("cancel", None, {"floor_id": "cancel_floor"}),
        ]
        for action, ref, fields in cycle:
            events.append((action, ref, dict(fields, at=at)))
            if len(events) == count:
                return events
            at += timedelta(days=rng.randint(1, 5))
    return events


def transact(conn, action, fields):
    # Each statement commits independently in autocommit mode. Return the
    # actual database-generated identity, milestones and booking amount.
    row = conn.execute(SQL[action] + " RETURNING *", fields).fetchone()
    if row is None:
        raise ValueError(f"{action}: floor {fields['floor_id']} is absent or ineligible")
    return row


def emit(**record):
    print(json.dumps(record, default=str), flush=True)


def parser():
    cli = argparse.ArgumentParser(description=__doc__)
    commands = cli.add_subparsers(dest="command", required=True)
    run = commands.add_parser("run", help="run a bounded sequence on new synthetic projects")
    run.add_argument("--run-id", required=True, help="unique label for these projects")
    run.add_argument("--seed", type=int, default=1)
    run.add_argument("--events", type=int, default=9)
    run.add_argument("--interval", type=float, default=1, help="seconds to wait between commits")
    run.add_argument("--start-at", type=timestamp, help="first business timestamp, including UTC offset")
    run.add_argument("--preview", action="store_true", help="print the plan without connecting")
    for action in SQL:
        cmd = commands.add_parser(action)
        if action != "cancel":
            cmd.add_argument("--at", type=timestamp)
        if action in ("project", "rate"):
            cmd.add_argument("--city", choices=CITIES, required=True)
        if action == "project":
            cmd.add_argument("--name", required=True)
        elif action == "rate":
            cmd.add_argument("--price", type=positive_decimal, required=True)
        elif action == "floor":
            cmd.add_argument("--project-id", type=int, required=True)
            cmd.add_argument("--number", type=int, required=True)
            cmd.add_argument("--area", type=positive_decimal, required=True)
        else:
            cmd.add_argument("--floor-id", type=int, required=True)
    return cli


def main(argv=None):
    cli = parser()
    args = cli.parse_args(argv)
    now = datetime.now(timezone.utc)
    if args.command == "run":
        if not re.fullmatch(r"[A-Za-z0-9_-]{1,48}", args.run_id):
            cli.error("Use 1 to 48 letters, digits, hyphens or underscores for --run-id")
        if not 1 <= args.events <= 10000 or not math.isfinite(args.interval) or not 0 <= args.interval <= threading.TIMEOUT_MAX:
            cli.error("Use 1 to 10000 events and a finite nonnegative interval")
        start = args.start_at or now - timedelta(days=5 * (args.events - 1))
        events = plan(args.run_id, args.seed, args.events, start)
        if events[-1][2]["at"] > now:
            cli.error("The run reaches a future milestone. Choose an earlier --start-at")
        if args.preview:
            for action, ref, fields in events:
                emit(action=action, ref=ref, fields=fields)
            return
    else:
        fields = vars(args).copy()
        action = fields.pop("command")
        fields["at"] = fields.get("at") or now
        events = [(action, None, fields)]

    stop = threading.Event()
    for signum in (signal.SIGINT, signal.SIGTERM, getattr(signal, "SIGBREAK", signal.SIGINT)):
        signal.signal(signum, lambda *_: stop.set())
    password = (ROOT / ".local-postgres/construction_writer").read_text().strip()
    refs = {}
    with psycopg.connect(host="127.0.0.1", port=5432, dbname="construction",
                         user="construction_writer", password=password, autocommit=True,
                         application_name="construction-simulator", row_factory=dict_row,
                         connect_timeout=5, options="-c statement_timeout=15000") as conn:
        if args.command == "run":
            lock = conn.execute("SELECT pg_try_advisory_lock(73153,hashtext(%s)) AS acquired",
                                (args.run_id,)).fetchone()
            if not lock["acquired"] or conn.execute(
                "SELECT 1 FROM construction.projects WHERE project_name=%s", (events[0][2]["name"],)
            ).fetchone():
                raise ValueError("Run label is active or already committed. Inspect its projects before retrying")
            cards = [fields for action, _, fields in events if action == "rate"]
            if cards and conn.execute("""
                SELECT 1 FROM construction.rate_cards r JOIN
                    unnest(%s::construction.city_name[], %s::timestamptz[]) AS proposed(city, at)
                    ON (r.city, r.effective_from) = (proposed.city, proposed.at) LIMIT 1
            """, ([c["city"] for c in cards], [c["at"] for c in cards])).fetchone():
                raise ValueError("A proposed city rate already exists at this time. Choose another --start-at")
        committed = 0
        for action, ref, fields in events:
            if stop.is_set():
                break
            params = fields.copy()
            for key in ("project_id", "floor_id"):
                if isinstance(params.get(key), str):
                    params[key] = refs[params[key]]
            row = transact(conn, action, params)
            if ref:
                refs[ref] = row["project_id" if action == "project" else "floor_id"]
            committed += 1
            emit(step=committed, action=action, row=row)
            if committed < len(events) and stop.wait(args.interval):
                break
        emit(committed=committed, interrupted=stop.is_set())


if __name__ == "__main__":
    try:
        main()
    except psycopg.Error as exc:
        print(f"PostgreSQL: {exc.sqlstate or 'connection error'}; "
              f"{exc.diag.message_primary or 'inspect committed rows before retrying'}", file=sys.stderr)
        sys.exit(1)
    except (OSError, ValueError) as exc:
        sys.exit(str(exc))
