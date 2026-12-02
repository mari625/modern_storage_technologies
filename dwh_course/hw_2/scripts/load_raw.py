"""
Загрузка raw-данных из CSV в Postgres.
- Создаёт схему raw, если её нет.
- Загружает каждый CSV как отдельную таблицу.
- Идемпотентен: повторный запуск заменяет данные.
"""
import os
from pathlib import Path

import pandas as pd
from sqlalchemy import create_engine, text

RAW_DIR = Path("data/raw")

DB_HOST = os.getenv("PGHOST", "127.0.0.1")
DB_PORT = os.getenv("PGPORT", "5433")
DB_NAME = os.getenv("PGDATABASE", "dwh")
DB_USER = os.getenv("PGUSER", "hse2026")
DB_PASSWORD = os.getenv("PGPASSWORD", "hse2026")

SCHEMA = "raw"

TABLES = {
    "sales.csv":      "sales",
    "customers.csv":  "customers",
    "products.csv":   "products",
    "employees.csv":  "employees",
}

engine = create_engine(
    f"postgresql+psycopg2://{DB_USER}:{DB_PASSWORD}@{DB_HOST}:{DB_PORT}/{DB_NAME}"
)

with engine.begin() as conn:
    conn.execute(text(f"CREATE SCHEMA IF NOT EXISTS {SCHEMA}"))
print(f"Schema '{SCHEMA}' ready.")

with engine.begin() as conn:
    for table_name in TABLES.values():
        conn.execute(text(f"DROP TABLE IF EXISTS raw.{table_name} CASCADE"))
        print(f"Dropped raw.{table_name} CASCADE")

for csv_name, table_name in TABLES.items():
    csv_path = RAW_DIR / csv_name

    if not csv_path.exists():
        print(f"SKIP {csv_name}: file not found")
        continue

    df = pd.read_csv(csv_path)

    df.to_sql(
        name=table_name,
        con=engine,
        schema=SCHEMA,
        if_exists="append",
        index=False,
        method="multi",
        chunksize=1000,
    )

    print(f"Loaded {csv_name} → {SCHEMA}.{table_name} ({len(df)} rows)")

print("\nDone.")