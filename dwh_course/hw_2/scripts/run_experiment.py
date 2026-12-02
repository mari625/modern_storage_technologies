"""
Диагностические эксперименты для ELT-пайплайна.
Покрывает 4 случая: duplicate, overlap, late, second_source.

Читает фикстуры из /opt/airflow/fixtures/.

Использование:
    python experiments.py apply <case>
    python experiments.py rollback <case>
    python experiments.py rollback all
"""

import sys
from pathlib import Path

import pandas as pd
from sqlalchemy import create_engine, text

FIXTURES = Path("/opt/airflow/fixtures")
ENGINE = create_engine("postgresql+psycopg2://hse2026:hse2026@postgres:5432/dwh")


def read_fixture(name: str) -> pd.DataFrame:
    path = FIXTURES / name
    if not path.exists():
        raise FileNotFoundError(f"Fixture not found: {path}")
    return pd.read_csv(path, comment="#")


def apply_duplicate():
    df = read_fixture("duplicate.csv")
    df.to_sql("sales", ENGINE, schema="raw", if_exists="append", index=False)
    print(f"[duplicate] Applied — {len(df)} row(s) from duplicate.csv")


def rollback_duplicate():
    with ENGINE.begin() as conn:
        conn.execute(text("""
            DELETE FROM raw.sales
            WHERE ctid NOT IN (
                SELECT MIN(ctid) FROM raw.sales GROUP BY "SalesID"
            )
        """))
    print("[duplicate] Rolled back")


def apply_overlap():
    df = read_fixture("overlap.csv")
    with ENGINE.begin() as conn:
        conn.execute(text("DROP TABLE IF EXISTS raw.customer_history_synthetic"))
        conn.execute(text("""
            CREATE TABLE raw.customer_history_synthetic (
                customer_id INTEGER NOT NULL,
                attribute   TEXT    NOT NULL,
                value       TEXT    NOT NULL,
                valid_from  DATE    NOT NULL,
                valid_to    DATE
            )
        """))
    df.to_sql(
        "customer_history_synthetic", ENGINE, schema="raw",
        if_exists="append", index=False,
    )
    print(f"[overlap] Applied — {len(df)} rows from overlap.csv")


def rollback_overlap():
    with ENGINE.begin() as conn:
        conn.execute(text("DROP TABLE IF EXISTS raw.customer_history_synthetic"))
    print("[overlap] Rolled back")


def apply_late():
    df = read_fixture("late.csv")
    with ENGINE.begin() as conn:
        conn.execute(text("""
            CREATE TABLE IF NOT EXISTS raw._late_rollback (
                sales_id INTEGER PRIMARY KEY,
                old_qty  INTEGER NOT NULL
            )
        """))
        for _, row in df.iterrows():
            sales_id = int(row["SalesID"])
            new_qty = int(row["Quantity"])

            old = conn.execute(text("""
                SELECT "Quantity" FROM raw.sales WHERE "SalesID" = :sid
            """), {"sid": sales_id}).fetchone()

            if old is None:
                raise RuntimeError(f"SalesID {sales_id} not found in raw.sales")

            conn.execute(text("""
                INSERT INTO raw._late_rollback (sales_id, old_qty)
                VALUES (:sid, :old)
                ON CONFLICT (sales_id) DO UPDATE SET old_qty = EXCLUDED.old_qty
            """), {"sid": sales_id, "old": old[0]})

            conn.execute(text("""
                UPDATE raw.sales SET "Quantity" = :q WHERE "SalesID" = :sid
            """), {"q": new_qty, "sid": sales_id})

    print(f"[late] Applied — {len(df)} row(s) from late.csv")


def rollback_late():
    with ENGINE.begin() as conn:
        exists = conn.execute(text("""
            SELECT to_regclass('raw._late_rollback')
        """)).scalar()
        
        if exists is not None:
            conn.execute(text("""
                UPDATE raw.sales s
                SET "Quantity" = r.old_qty
                FROM raw._late_rollback r
                WHERE s."SalesID" = r.sales_id
            """))
            conn.execute(text("DROP TABLE IF EXISTS raw._late_rollback"))
        print("[late] Rolled back")
        

def apply_second_source():
    df = read_fixture("second_source.csv")
    with ENGINE.begin() as conn:
        conn.execute(text("DROP TABLE IF EXISTS raw.sales_second_source"))
        conn.execute(text("""
            CREATE TABLE raw.sales_second_source (
                source_system   TEXT    NOT NULL,
                "SalesID"       INTEGER NOT NULL,
                "CustomerID"    INTEGER,
                "ProductID"     INTEGER,
                "SalesPersonID" INTEGER,
                "SalesDate"     DATE,
                "Quantity"      INTEGER,
                "Discount"      NUMERIC(10,2)
            )
        """))
    df.to_sql(
        "sales_second_source", ENGINE, schema="raw",
        if_exists="append", index=False,
    )
    print(f"[second_source] Applied — {len(df)} row(s) from second_source.csv")


def rollback_second_source():
    with ENGINE.begin() as conn:
        conn.execute(text("DROP TABLE IF EXISTS raw.sales_second_source"))
    print("[second_source] Rolled back")


CASES = {
    "duplicate":     (apply_duplicate,     rollback_duplicate),
    "overlap":       (apply_overlap,       rollback_overlap),
    "late":          (apply_late,          rollback_late),
    "second_source": (apply_second_source, rollback_second_source),
}


def rollback_all():
    for name, (_, rollback) in CASES.items():
        try:
            rollback()
        except Exception as e:
            print(f"[{name}] Rollback failed: {e}")


def main():
    if len(sys.argv) < 2:
        print(__doc__)
        return

    command = sys.argv[1]
    case = sys.argv[2] if len(sys.argv) > 2 else None

    if command == "apply":
        if case not in CASES:
            print(f"Unknown case: {case}")
            print(f"Available: {', '.join(CASES)}")
            return
        CASES[case][0]()
    elif command == "rollback":
        if case == "all":
            rollback_all()
        elif case in CASES:
            CASES[case][1]()
        else:
            print(f"Unknown case: {case}")
    else:
        print(__doc__)


if __name__ == "__main__":
    main()