#!/usr/bin/env bash
set -euo pipefail

COMPOSE="docker compose -f docker-compose.yml"
CH="$COMPOSE exec -T clickhouse clickhouse-client --user hse2026 --password hse2026"

echo "== load_ch_from_pg: очистка CH =="
$CH --multiquery <<'SQL'
TRUNCATE TABLE IF EXISTS marts.mart_sales_by_class_day_raw;
TRUNCATE TABLE IF EXISTS raw.dim_product;
TRUNCATE TABLE IF EXISTS raw.sales_a;
TRUNCATE TABLE IF EXISTS raw.sales_b;
SQL

echo "== load_ch_from_pg: измерение (dim_product) =="
$CH --multiquery <<'SQL'
INSERT INTO raw.dim_product
SELECT product_key, product_id, product_name, price, class
FROM postgresql('postgres:5432', 'dwh', 'dim_product',
                'hse2026', 'hse2026', 'dbt_dev_candidate');
SQL

echo "== load_ch_from_pg: факт (fact_sale) → sales_a и sales_b =="
$CH --multiquery <<'SQL'
INSERT INTO raw.sales_a
SELECT sales_id, product_key, customer_key, employee_key,
       sales_date, quantity, discount, toDecimal64(revenue, 4) AS revenue
FROM postgresql('postgres:5432', 'dwh', 'fact_sale',
                'hse2026', 'hse2026', 'dbt_dev_candidate');

INSERT INTO raw.sales_b
SELECT sales_id, product_key, customer_key, employee_key,
       sales_date, quantity, discount, toDecimal64(revenue, 4) AS revenue
FROM postgresql('postgres:5432', 'dwh', 'fact_sale',
                'hse2026', 'hse2026', 'dbt_dev_candidate');
SQL

echo "== load_ch_from_pg: счётчики =="
$CH --multiquery <<'SQL'
SELECT 'sales_a'     AS t, count() AS n FROM raw.sales_a
UNION ALL SELECT 'sales_b',     count() FROM raw.sales_b
UNION ALL SELECT 'dim_product', count() FROM raw.dim_product
UNION ALL SELECT 'mart',        count() FROM marts.mart_sales_by_class_day_raw;
SQL