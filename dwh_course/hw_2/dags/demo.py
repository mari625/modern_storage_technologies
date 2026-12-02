"""
Логика ELT-пайплайна для Grocery Sales.
Вызывается из DAG-а. Может использоваться и как CLI.
"""
import json
import os
import subprocess
from datetime import date
from pathlib import Path

import psycopg2

import pandas as pd
from sqlalchemy import create_engine, text


BASE = Path(__file__).resolve().parents[1]
FIXTURES = Path(os.environ.get("FIXTURE_DIR", str(BASE / "fixtures")))
DBT_DIR = Path(os.environ.get("DBT_DIR", "/opt/airflow/dbt"))
DBT_BIN = os.environ.get("DBT_BIN", "dbt")

START = "2018-03-01"
END = "2018-03-08"


def connect():
    return psycopg2.connect(
        host=os.environ.get("PGHOST", "postgres"),
        port=os.environ.get("PGPORT", "5432"),
        dbname=os.environ.get("PGDATABASE", "dwh"),
        user=os.environ.get("PGUSER", "hse2026"),
        password=os.environ.get("PGPASSWORD", "hse2026"),
    )


def validate_interval(interval_start=START, interval_end=END):
    start, end = date.fromisoformat(interval_start), date.fromisoformat(interval_end)
    if start >= end:
        raise ValueError(f"Expected nonempty interval [start, end), got [{start}, {end})")
    return start, end

def load_raw():
    script = BASE / "scripts" / "load_raw.py"
    if not script.exists():
        raise FileNotFoundError(f"Missing {script}")

    print(f"=== running {script.name} ===", flush=True)
    result = subprocess.run(
        ["python", str(script)],
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
    )
    print(result.stdout, end="", flush=True)
    result.check_returncode()

def run_dbt(stage, interval_start=START, interval_end=END):
    variables = json.dumps({
        "interval_start": interval_start,
        "interval_end": interval_end,
    })
    cmd = [
        DBT_BIN, stage,
        "--project-dir", str(DBT_DIR),
        "--profiles-dir", str(DBT_DIR),
        "--vars", variables,
        "--target-path", "/tmp/hse_dbt_target",
        "--log-path", "/tmp/hse_dbt_logs",
        "--no-partial-parse"
    ]
    print(f"=== dbt {stage} ===", flush=True)
    result = subprocess.run(
        cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
    )
    print(result.stdout, end="", flush=True)
    result.check_returncode()


def publish(interval_start=START, interval_end=END):
    with connect() as conn, conn.cursor() as cur:
        cur.execute("""
            SELECT to_regclass('dbt_dev_candidate.mart_sales_by_class_day')
        """)
        if cur.fetchone()[0] is None:
            raise ValueError(
                "Table dbt_dev_candidate.mart_sales_by_class_day does not exist. "
                "Run dbt run first."
            )

        cur.execute("""
            SELECT sales_date, product_class, total_revenue,
                   total_quantity, sales_count, avg_discount, NOW()
            FROM dbt_dev_candidate.mart_sales_by_class_day
            WHERE sales_date >= %s AND sales_date < %s
        """, (interval_start, interval_end))
        rows = cur.fetchall()

        if not rows:
            raise ValueError(
                f"No rows in candidate for interval "
                f"[{interval_start}, {interval_end})"
            )

        cur.execute("""
            DELETE FROM public.published_sales
            WHERE sales_date >= %s AND sales_date < %s
        """, (interval_start, interval_end))

        cur.executemany("""
            INSERT INTO public.published_sales
                (sales_date, product_class, total_revenue,
                 total_quantity, sales_count, avg_discount, published_at)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
        """, rows)

        conn.commit()

        cur.execute("""
            SELECT COUNT(*), SUM(total_revenue), MAX(published_at)
            FROM public.published_sales
            WHERE sales_date >= %s AND sales_date < %s
        """, (interval_start, interval_end))
        count, revenue, published_at = cur.fetchone()

    print(f"Published: {count} rows, total revenue = {revenue} at {published_at}", flush=True)
    return {"rows": count, "revenue": float(revenue), "published_at": {str(published_at)}}

def run_pipeline(interval_start=START, interval_end=END):
    start, end = validate_interval(interval_start, interval_end)
    run_dbt("run", str(start), str(end))
    run_dbt("test", str(start), str(end))
    return publish(str(start), str(end))

def status():
    with connect() as conn, conn.cursor() as cur:
        cur.execute("""
            SELECT to_regclass('marts.mart_sales_by_class_day') AS name
        """)
        if cur.fetchone()[0] is None:
            return {"initialized": False, "next": "run dbt"}

        cur.execute("""
            SELECT
                MIN(sales_date), MAX(sales_date),
                COUNT(*), SUM(total_revenue)
            FROM marts.mart_sales_by_class_day
        """)
        min_d, max_d, rows, revenue = cur.fetchone()

    return {
        "initialized": True,
        "date_range": [str(min_d), str(max_d)],
        "rows": rows,
        "total_revenue": float(revenue or 0),
    }
