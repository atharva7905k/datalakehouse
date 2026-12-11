"""Run with Python from any directory. Uses Compose and the image's psql only."""
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
COMPOSE = ["docker", "compose", "-f", str(ROOT / "docker/docker-compose.yml")]
WRITER = "construction_writer"
CDC = "construction_cdc"


def client(role):
    args = ["psql", "-XqAtw", "-v", "ON_ERROR_STOP=1", "-d", "construction"]
    if role == "postgres":
        return COMPOSE + ["exec", "-T", "--user", "postgres", "postgres", *args]
    # Pass only the role name in argv. Read the secret inside the container.
    login = 'export PGPASSWORD="$(cat /run/secrets/$1)"; role=$1; shift; exec "$@" -h 127.0.0.1 -U "$role"'
    return COMPOSE + ["exec", "-T", "postgres", "sh", "-c", login, "login", role, *args]


def query(role, sql):
    result = subprocess.run(client(role), input=sql, text=True, capture_output=True, timeout=45)
    if result.returncode:
        raise RuntimeError(result.stderr)
    return result.stdout.strip()


def expect(actual, expected):
    if actual != expected:
        raise AssertionError(f"Expected {expected!r}, received {actual!r}")


def denied(statement, sqlstate):
    # Match the specific rejection. Unexpected success fails the entire test.
    return f"""DO $$ BEGIN
        {statement};
        RAISE EXCEPTION USING ERRCODE='XX000', MESSAGE='expected rejection';
    EXCEPTION WHEN SQLSTATE '{sqlstate}' THEN NULL; END $$;
    """


SETUP = "BEGIN; SET LOCAL search_path=construction,pg_catalog; SET LOCAL timezone='Asia/Kolkata';\n"
FLOOR = "project_id=(SELECT project_id FROM projects WHERE project_name='Demo Terraces') AND floor_number=3"
FINGERPRINT = """
SELECT
  (SELECT md5(string_agg(to_jsonb(p)::text, ',' ORDER BY project_id)) FROM construction.projects p),
  (SELECT md5(string_agg(to_jsonb(f)::text, ',' ORDER BY floor_id)) FROM construction.floors f),
  (SELECT md5(string_agg(to_jsonb(r)::text, ',' ORDER BY rate_id)) FROM construction.rate_cards r);
"""


def permissions():
    for role in (WRITER, CDC):
        checks = denied("CREATE TABLE construction.forbidden(x int)", "42501")
        checks += denied("ALTER PUBLICATION construction_pub OWNER TO CURRENT_USER", "42501")
        expect(query(role, SETUP + checks + "SELECT current_user; ROLLBACK;"), role)
    expect(query(CDC, SETUP + denied("DELETE FROM floors WHERE false", "42501")
                 + "SELECT (SELECT count(*) FROM projects),(SELECT count(*) FROM floors),"
                   "(SELECT count(*) FROM rate_cards); ROLLBACK;"), "4|15|5")
    expect(query("postgres", """SELECT rolname,rolreplication,rolsuper,rolcreatedb,rolcreaterole
        FROM pg_roles WHERE rolname IN ('construction_writer','construction_cdc') ORDER BY 1;"""),
           "construction_cdc|t|f|f|f\nconstruction_writer|f|f|f|f")
    expect(query("postgres", """SELECT current_setting('wal_level'),current_setting('max_replication_slots'),
        current_setting('max_wal_senders'),current_setting('max_slot_wal_keep_size');
        SELECT schemaname||'.'||tablename FROM pg_publication_tables
        WHERE pubname='construction_pub' ORDER BY 1;"""),
           "logical|4|4|1GB\nconstruction.floors\nconstruction.projects\nconstruction.rate_cards")


def business_rules():
    sql = SETUP
    insert = "INSERT INTO floors(project_id,floor_number,area_sqft) VALUES"
    project = "(SELECT project_id FROM projects WHERE project_name='Demo Terraces')"
    rate = "INSERT INTO rate_cards(city,effective_from,inr_per_sqft) VALUES"
    failures = [
        (f"{insert} (-1,42,100)", "23503"),
        (f"{insert} ({project},1,100)", "23505"),
        (f"{insert} ({project},42,0)", "23514"),
        (f"{rate} ('Mumbai','2024-01-01',100)", "23505"),
        (f"{rate} ('Mumbai','2020-01-01',-1)", "23514"),
        ("UPDATE floors SET status='other'", "22P02"),
        ("UPDATE floors SET status='sold' WHERE status='planned'", "P0001"),
        ("UPDATE floors SET status='under_construction',construction_started_at='2001-01-01' WHERE status='planned'", "23514"),
        ("UPDATE floors SET completed_at=NULL WHERE status='completed'", "P0001"),
        ("UPDATE floors SET area_sqft=1 WHERE status='sold'", "P0001"),
        ("UPDATE floors SET booked_inr=1 WHERE false", "42501"),
        ("UPDATE rate_cards SET inr_per_sqft=1 WHERE false", "42501"),
        ("DELETE FROM floors WHERE status='completed'", "P0001"),
        ("DELETE FROM floors WHERE status='sold'", "P0001"),
    ]
    for statement, state in failures:
        sql += denied(statement, state)
    sql += """
    DELETE FROM floors WHERE status IN ('planned','under_construction');
    SELECT count(*) FROM floors WHERE status IN ('planned','under_construction');
    INSERT INTO projects(project_name,city,created_at) VALUES ('Acceptance','Pune','2000-01-01');
    INSERT INTO floors(project_id,floor_number,area_sqft,created_at)
    SELECT project_id,1,10.55,'2000-01-02' FROM projects WHERE project_name='Acceptance';
    """
    fixture = "project_id=(SELECT project_id FROM projects WHERE project_name='Acceptance')"
    sql += f"UPDATE floors SET status='under_construction',construction_started_at='2000-01-03' WHERE {fixture};"
    sql += f"UPDATE floors SET status='completed',completed_at='2000-01-04' WHERE {fixture};"
    sql += denied(f"UPDATE floors SET status='sold',sold_at='2000-01-05' WHERE {fixture}", "P0001")
    sql += f"SELECT status,booked_inr IS NULL FROM floors WHERE {fixture};"
    sql += f"{rate} ('Pune','2000-01-05',100.25),('Mumbai','2000-01-05',900);"
    sql += f"UPDATE floors SET status='sold',sold_at='2000-01-05' WHERE {fixture};"
    sql += f"{rate} ('Pune','2000-01-04',150),('Pune','2000-01-06',250);"
    sql += f"""SELECT booked_inr, city, inr_per_sqft FROM floors JOIN rate_cards ON booked_rate_id=rate_id
               WHERE {fixture};"""
    # Retroactive rate that would win the lookup for an already booked seed sale.
    sql += f"{rate} ('Pune','2024-06-29',9999);"
    sql += f"""SELECT booked_inr, inr_per_sqft, r.city FROM floors f JOIN rate_cards r ON f.booked_rate_id=r.rate_id
               WHERE f.project_id={project} AND f.floor_number IN (1,2) ORDER BY f.floor_number;
               ROLLBACK;"""
    expect(query(WRITER, sql), "0\ncompleted|t\n1057.64|Pune|100.25\n5050000.00|5000.00|Pune\n5610000.00|5500.00|Pune")


def concurrent_booking():
    # Hold a rate insert open, observe the booking waiting on that specific
    # session, then roll both transactions back. Leave seed business rows intact.
    with subprocess.Popen(client(WRITER), stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                          text=True) as holder, ThreadPoolExecutor(max_workers=1) as pool:
        try:
            holder.stdin.write(SETUP + """SET LOCAL idle_in_transaction_session_timeout='30s';
                INSERT INTO rate_cards(city,effective_from,inr_per_sqft) VALUES ('Pune','2024-09-01',9999);
                SELECT pg_backend_pid();
            """)
            holder.stdin.flush()
            pid = int(holder.stdout.readline())
            booking = pool.submit(query, WRITER, SETUP + f"""SET LOCAL lock_timeout='25s';
                UPDATE floors SET status='sold',sold_at='2024-10-01' WHERE {FLOOR} RETURNING booked_inr;
                ROLLBACK;""")
            for _ in range(12):
                waiting = query("postgres", f"SELECT EXISTS (SELECT FROM pg_stat_activity WHERE {pid}=ANY(pg_blocking_pids(pid)));")
                if waiting == "t":
                    break
                time.sleep(0.25)
            else:
                raise AssertionError("Booking did not wait for rate insertion")
        finally:
            holder.stdin.write("ROLLBACK;\n\\q\n")
            holder.stdin.flush()
        expect(booking.result(), "5665000.00")


if __name__ == "__main__":
    if sys.argv[1:] == ["--fingerprint"]:
        print(query(CDC, FINGERPRINT))
    else:
        for test in (permissions, business_rules, concurrent_booking):
            test()
            print(f"PASS {test.__name__}", flush=True)
