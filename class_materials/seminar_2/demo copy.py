"""Small deterministic teaching pipeline. Full rebuild; no incremental.

Commands: reset | scenario NAME | run [--interval-start DATE --interval-end DATE]
         status | verify
All source timestamps use UTC; source_version orders business changes.
Fixtures stay immutable. Every mutation is serialized by a PostgreSQL advisory
lock. Only run_pipeline may publish, after dbt tests and independent raw checks.
"""
import os

BASE = Path(__file__).resolve().parents[1]
FIXTURES = Path(os.environ.get("FIXTURE_DIR", str(BASE / "fixtures")))
DBT_DIR = Path(os.environ.get("DBT_DIR", str(BASE / "dbt")))
DBT_BIN = os.environ.get("DBT_BIN", "/opt/airflow/dbt/venv/bin/dbt")
SCENARIOS = ("baseline", "duplicate", "overlap", "late", "second-source")
START, END = "2026-09-19", "2026-09-21"
LOCK = 2026091902

def connect():  # 4 usages (1 dynamic)
    return psycopg2.connect(host=os.environ.get("PGHOST", "postgres"),
        port=os.environ.get("PGPORT", "5432"),
        dbname=os.environ.get("PGDATABASE", "dwh"),
        user=os.environ.get("PGUSER", "hse2026"),
        password=os.environ.get("PGPASSWORD", "hse2026"))

@contextmanager  # 3 usages
def locked():
    conn = connect()
    try:
        conn.autocommit = True
        with conn.cursor() as cur:
            cur.execute("select pg_advisory_lock(%s)", (LOCK,))
        conn.autocommit = False
        yield conn
    finally:
        conn.close()  # Session-level advisory lock released, including on failure.

def validate_interval(interval_start (fromisoformat) =START, interval_end (fromisoformat) =END):  # 2 usages
    start, end = date.fromisoformat(interval_start), date.fromisoformat(interval_end)
    if start >= end:
        raise ValueError(f"Expected nonempty half-open interval [start, end)")
    return start, end

def initialize(cur (execute)):  # 1 usage
    cur.execute("""
    create schema if not exists raw;
    create schema if not exists candidate;
    create table if not exists raw.trip_messages (
        message_id text not null, source_system text not null,
        trip_id bigint not null, source_version integer not null, status text not null,
        event_time timestamp not null, received_at timestamp not null,
        city_key integer not null, tariff_id integer not null,
        cost_rub numeric(12,2) not null, duration_sec integer not null
    );
    create table if not exists raw.tariff_versions (
        tariff_key integer not null, tariff_id integer not null,
        tariff_name text not null, valid_from date not null, valid_to date
    );
    create table if not exists raw.cities (city_key integer not null, city_name text not null);
    create table if not exists raw.demo_state (
        id integer primary key check (id = 1), scenario text not null,
        ready_start date not null, ready_end date not null
    );
    create table if not exists public.published_daily_trips (
        date_key date not null, city_key integer not null,
        completed_trips bigint not null, total_cost_rub numeric(12,2) not null,
        total_duration_sec bigint not null, avg_duration_sec numeric(12,2) not null,
        primary key (date_key, city_key)
    );
    """)

def load_csv(cur (copy_expert), table, filename):  # 2 usages
    # Table and filename come only from constant mappings, never from user input.
    with (FIXTURES / filename).open("r", encoding="utf-8") as handle:
        cur.copy_expert(f"copy raw.{table} from stdin with (format csv, header true)", handle)

def apply_scenario(scenario (in enum), reset=False):  # 8 usages
    if scenario not in SCENARIOS:
        raise ValueError(f"Unknown scenario: {scenario}")
    with locked() as conn:
        with conn, conn.cursor() as cur:
            if reset:
                cur.execute("truncate raw.tariff_versions")
                cur.execute("truncate raw.trip_messages")
            if scenario != "baseline":
                load_csv(cur, "tariff_versions" if scenario == "overlap" else "trip_messages",
                    f"{scenario}.csv")
            cur.execute("insert into raw.demo_state values (1,%s,%s,%s)", (scenario, START, END))
            if reset:
                cur.execute("delete from public.published_daily_trips")
    print(f"loaded {scenario}; published data {'cleared' if reset else 'preserved'}", flush=True)

def check_ready(cur (execute, fetchone), start (in), end (in)):  # 1 usage
    cur.execute("select ready_start, ready_end from raw.demo_state where id=1")
    row = cur.fetchone()
    if row is None or start < row[0] or end > row[1]:
        raise ValueError(f"Source is not declared ready for this interval; demo coverage is [2026-09-19,2026-09-21]")

def expected_from_raw(cur (execute, fetchall), start (in), end (in)):  # 1 usage
    """Independent Python reference, not the SQL used by dbt marts."""
    cur.execute("select source_system, trip_id, status, event_time, received_at, message_id, city_key, cost_rub, duration_sec, source_version from raw.trip_messages")
    latest = {}
    for row in cur.fetchall():
        key = row[:2]
        order = (row[9], row[4], row[5])
        if key not in latest or order > latest[key][0]:
            latest[key] = (order, row)
    totals = {}
    for _, row in latest.values():
        if row[2] != "completed" or not start <= row[3].date() < end:
            continue
        key = (row[3].date(), row[6])
        n, cost, duration = totals.get(key, (0, Decimal(0), 0))
        totals[key] = (n + 1, cost + row[7], duration + row[8])
    return totals

def run_pipeline(interval_start (fromisoformat, dumps, run, PIPE, STDOUT) =START, interval_end (fromisoformat, dumps, run, PIPE, STDOUT) =END, expected_scenario (dumps, run, PIPE, STDOUT) =None):  # 13 usages
    start, end = validate_interval(interval_start, interval_end)
    with locked() as conn:
        with conn, conn.cursor() as cur:
            check_ready(cur, start, end)
            if expected_scenario is not None:
                cur.execute("select scenario from raw.demo_state where id=1")
                actual_scenario = cur.fetchone()[0]
                if actual_scenario != expected_scenario:
                    raise ValueError(f"Source changed between DAG tasks: expected {expected_scenario}, got {actual_scenario}")
        conn.commit()
        variables = json.dumps({"interval_start": str(start), "interval_end": str(end)})
        for stage in ("run", "test"):
            print(f"=== dbt ({stage}: candidate only) ===", flush=True)
            # Forward subprocess output through Python so Airflow stores it in
            # this task's log visible in the UI (including failed test names).
            result = subprocess.run([DBT_BIN, stage, "--project-dir", str(DBT_DIR),
                "--profiles-dir", str(DBT_DIR), "--vars", variables,
                "--target-path", "/tmp/hse_dbt_target", "--log-path", "/tmp/hse_dbt_logs"],
                stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
            print(result.stdout, end="", flush=True)
            result.check_returncode()
        # The same session still owns the advisory lock. Scenario/CLI/DAG cannot
        # mutate raw or candidate between validation and publication.
        with conn, conn.cursor() as cur:
            print("=== independent check against raw ===", flush=True)
            expected = expected_from_raw(cur, start, end)
            cur.execute("select date_key, city_key, completed_trips, total_cost_rub, total_duration_sec from candidate.dm_daily_trips")
            actual = {(r[0], r[1]): tuple(r[2:]) for r in cur.fetchall()}
            if actual != expected:
                raise ValueError(f"Raw/candidate reconciliation failed: {actual!r} != {expected!r}")
            print("=== atomic publication of requested interval ===", flush=True)
            # DELETE + INSERT share one transaction. Readers see old or new
            # committed state. Other published intervals are preserved.
            cur.execute("delete from public.published_daily_trips where date_key >= %s and date_key < %s", (start, end))
            cur.execute("insert into public.published_daily_trips select * from candidate.dm_daily_trips")
    return status()

def status():  # 6 usages
    with connect() as conn, conn.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute("select to_regclass('raw.demo_state') as name")
        if cur.fetchone()["name"] is None:
            result = {"initialized": False, "next": "reset"}
        else:
            cur.execute("select * from raw.demo_state")
            state = cur.fetchone()
            cur.execute("select count(*) as n from raw.trip_messages")
            raw_rows = cur.fetchone()["n"]
            cur.execute("select to_regclass('candidate.fact_trip') as name")
            if cur.fetchone()["name"]:
                cur.execute("select count(*) as n from candidate.fact_trip")
                fact_rows = cur.fetchone()["n"]
            cur.execute("select * from public.published_daily_trips order by date_key, city_key")
            published = [dict(r) for r in cur.fetchall()]
            count = sum(r["completed_trips"] for r in published)
            cost = sum((r["total_cost_rub"] for r in published), Decimal(0))
            duration = sum(r["total_duration_sec"] for r in published)
            result = {"initialized": True, "scenario": state["scenario"] if state else None,
                "raw_rows": raw_rows, "fact_rows": fact_rows, "published": published,
                "published_totals": {"completed_trips": count, "total_cost_rub": cost,
                    "avg_duration_sec": Decimal(0)}}

def verify():  # 1 usage
    """Destructive only to the local teaching dataset. End at baseline."""
    apply_scenario("baseline", reset=True)
    baseline = run_pipeline()
    assert baseline["published_totals"] == {"completed_trips": 2, "total_cost_rub": Decimal(580), "avg_duration_sec": Decimal(750)}
    assert run_pipeline()["published"] == baseline["published"], "Rerun changed publication"
    apply_scenario("duplicate")
    assert run_pipeline()["published"] == baseline["published"], "Duplicate changed publication"
    # Redelivery of an older source version must not undo completion.
    with locked() as conn, conn.cursor() as cur:
        cur.execute("""insert into raw.trip_messages
            select message_id, source_system, trip_id, source_version, status,
            event_time, '2026-09-22 13:00:00'::timestamp,
            city_key, tariff_id, cost_rub, duration_sec
            from raw.trip_messages where message_id = 'm1'""")
    assert run_pipeline()["published"] == baseline["published"], "Old version replaced current"
    apply_scenario("overlap")
    try:
        run_pipeline()
    except subprocess.CalledProcessError:
        pass
    else:
        raise AssertionError("Overlapping tariff versions were accepted")
    assert status()["published"] == baseline["published"], "Failed test changed publication"
    apply_scenario("late")
    assert run_pipeline()["published_totals"]["total_cost_rub"] == Decimal(580)
    apply_scenario("second-source")
    result = run_pipeline()
    assert result["published_totals"] == {"completed_trips": 3, "total_cost_rub": Decimal(650), "avg_duration_sec": Decimal(600)}
    apply_scenario("baseline")
    run_pipeline()
    try:
        run_pipeline(interval_start="2026-09-19", interval_end="2026-09-22")
    except ValueError:
        pass
    else:
        raise AssertionError("Unready interval was accepted")
    assert status()["published"] == baseline["published"]
    run_pipeline(interval_start="2026-09-19", interval_end="2026-09-20")
    assert status()["published"] == baseline["published"], "Partial interval removed another day"
    run_pipeline()
    with connect() as conn, conn.cursor() as cur:
        cur.execute("select trip_id, tariff_key from candidate.fact_trip order by trip_id")
        assert cur.fetchall() == [(101, 701), (103, 702)], "Historical tariff boundary is wrong"
    print("PASS: baseline, retry, duplicate, blocked overlap with preserved publication, late correction, second source, readiness, partial interval, SCD boundary, reordered old version", flush=True)

def main():  # 1 usage
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    for name in ("reset", "status", "verify"):
        commands.add_parser(name)
    scenario = commands.add_parser("scenario")
    scenario.add_argument("name", choices=SCENARIOS)
    run = commands.add_parser("run")
    run.add_argument("--interval-start", default=START)
    run.add_argument("--interval-end", default=END)
    args = parser.parse_args()
    if args.command == "reset":
        apply_scenario("baseline", reset=True)
    elif args.command == "scenario":
        apply_scenario(args.name)
    elif args.command == "run":
        run_pipeline(args.interval_start, args.interval_end)
    elif args.command == "verify":
        verify()
    else:
        status()

if __name__ == "__main__":
    main()