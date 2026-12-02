#!/usr/bin/env bash
set -euo pipefail

CH="docker compose -f docker-compose.yml exec -T clickhouse clickhouse-client --user hse2026 --password hse2026"

echo "== Пачка 1 =="
$CH --multiquery < sql/insert_batch1.sql
$CH --multiquery < sql/check_mart_after_batches.sql

echo "== Пачка 2 =="
$CH --multiquery < sql/insert_batch2.sql
$CH --multiquery < sql/check_mart_after_batches.sql

echo "== Повторная доставка (демонстрация ограничения) =="
$CH --multiquery < sql/insert_duplicate.sql
$CH --multiquery < sql/check_mart_after_batches.sql

echo "== Средняя метрика (mart vs raw) =="
$CH --multiquery < sql/check_avg_metric.sql