#!/usr/bin/env bash
set -euo pipefail

CH="docker compose -f docker-compose.yml exec -T clickhouse clickhouse-client --user hse2026 --password hse2026"

mkdir -p results

echo "== 0. Принудительный merge витрины =="
$CH --query "OPTIMIZE TABLE marts.mart_sales_by_class_day_raw FINAL"
$CH --query "SELECT count() AS mart_rows FROM marts.mart_sales_by_class_day_raw"

echo "== 1. Два варианта сортировки MergeTree =="
$CH --multiquery < sql/check_sorting.sql

echo "== 2. Одинаковый набор в sales_a / sales_b =="
$CH --multiquery < sql/check_counts.sql

echo "== 3. Структура витрины =="
$CH --multiquery < sql/check_mart_structure.sql

echo "== 4. Счётчик витрины =="
$CH --multiquery < sql/check_mart_count.sql

echo "== 5. Витрина vs источник =="
$CH --multiquery < sql/mart_vs_source.sql   > results/mart.tsv
$CH --multiquery < sql/source_vs_mart.sql   > results/source.tsv

if diff -q results/source.tsv results/mart.tsv > /dev/null; then
    echo "OK: mart = source (все группы, все метрики)"
else
    echo "FAIL: mart != source"
    diff results/source.tsv results/mart.tsv | head -20
    exit 1
fi

echo "== DONE =="
echo "Результаты: results/mart.tsv, results/source.tsv"