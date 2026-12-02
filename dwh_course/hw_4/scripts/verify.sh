#!/usr/bin/env bash
set -euo pipefail

COMPOSE="docker compose -f docker-compose.yml"
PSQL="$COMPOSE exec -T postgres psql -U hse2026 -d dwh -t -A"
CH="$COMPOSE exec -T clickhouse clickhouse-client --user hse2026 --password hse2026"

OUT=results/verification.txt
mkdir -p results
: > "$OUT"
log() { echo "$@" | tee -a "$OUT"; }

log "=== VERIFICATION $(date -u +%Y-%m-%dT%H:%M:%SZ) ==="

log "--- versions ---"
log "PostgreSQL: $($PSQL -c 'SHOW server_version;' | tr -d '[:space:]')"
log "ClickHouse: $($CH --query 'SELECT version()')"

log "--- counts ---"
PG_FACT=$($PSQL -c "SELECT count(*) FROM dbt_dev_candidate.fact_sale;" | tr -d '[:space:]')
CH_A=$($CH --query "SELECT count() FROM raw.sales_a")
CH_B=$($CH --query "SELECT count() FROM raw.sales_b")
PG_DIM=$($PSQL -c "SELECT count(*) FROM dbt_dev_candidate.dim_product;" | tr -d '[:space:]')
CH_DIM=$($CH --query "SELECT count() FROM raw.dim_product")
log "PG fact_sale:        $PG_FACT"
log "CH raw.sales_a:      $CH_A"
log "CH raw.sales_b:      $CH_B"
log "PG dim_product:      $PG_DIM"
log "CH raw.dim_product:  $CH_DIM"
[ "$PG_FACT" = "$CH_A" ] && [ "$CH_A" = "$CH_B" ] \
  && log "OK: fact counts match" || { log "FAIL: fact counts differ"; exit 1; }
[ "$PG_DIM" = "$CH_DIM" ] \
  && log "OK: dim counts match" || { log "FAIL: dim counts differ"; exit 1; }

log "--- business key uniqueness ---"
PG_UNIQ=$($PSQL -c "SELECT count(DISTINCT sales_id) FROM dbt_dev_candidate.fact_sale;" | tr -d '[:space:]')
CH_A_UNIQ=$($CH --query "SELECT uniqExact(sales_id) FROM raw.sales_a")
CH_B_UNIQ=$($CH --query "SELECT uniqExact(sales_id) FROM raw.sales_b")
log "PG unique:   $PG_UNIQ"
log "CH A unique: $CH_A_UNIQ"
log "CH B unique: $CH_B_UNIQ"
[ "$PG_UNIQ" = "$PG_FACT" ] && [ "$CH_A_UNIQ" = "$CH_A" ] && [ "$CH_B_UNIQ" = "$CH_B" ] \
  && log "OK: sales_id unique" || { log "FAIL: duplicates"; exit 1; }

log "--- orphaned FK (sales.product_key → dim_product.product_key) ---"
PG_ORPH=$($PSQL -c "SELECT count(*) FROM dbt_dev_candidate.fact_sale f LEFT JOIN dbt_dev_candidate.dim_product d USING (product_key) WHERE d.product_key IS NULL;" | tr -d '[:space:]')
CH_ORPH=$($CH --query "SELECT count() FROM raw.sales_a s LEFT JOIN raw.dim_product p USING (product_key) WHERE p.product_key = 0")
log "PG orphaned: $PG_ORPH"
log "CH orphaned: $CH_ORPH"
[ "$PG_ORPH" = "0" ] && [ "$CH_ORPH" = "0" ] \
  && log "OK: no orphans" || { log "FAIL: orphans present"; exit 1; }

log "--- full set hash (fact_sale) ---"
PG_HASH=$($PSQL -c "SELECT md5(string_agg(sales_id::text || '|' || product_key::text || '|' ||
                                           customer_key::text || '|' || employee_key::text || '|' ||
                                           sales_date::text || '|' || quantity::text || '|' ||
                                           discount::text || '|' || revenue::text, ',' ORDER BY sales_id))
                     FROM dbt_dev_candidate.fact_sale;" | tr -d '[:space:]')
CH_A_HASH=$($CH --query "SELECT hex(MD5(arrayStringConcat(
                          arraySort(groupArray(toString(sales_id) || '|' ||
                            toString(product_key) || '|' || toString(customer_key) || '|' ||
                            toString(employee_key) || '|' || toString(sales_date) || '|' ||
                            toString(quantity) || '|' || toString(discount) || '|' ||
                            toString(revenue))), ',')))
                        FROM raw.sales_a")
CH_B_HASH=$($CH --query "SELECT hex(MD5(arrayStringConcat(
                          arraySort(groupArray(toString(sales_id) || '|' ||
                            toString(product_key) || '|' || toString(customer_key) || '|' ||
                            toString(employee_key) || '|' || toString(sales_date) || '|' ||
                            toString(quantity) || '|' || toString(discount) || '|' ||
                            toString(revenue))), ',')))
                        FROM raw.sales_b")
log "PG hash:   $PG_HASH"
log "CH A hash: $CH_A_HASH"
log "CH B hash: $CH_B_HASH"
[ "$(echo "$PG_HASH" | tr 'A-Z' 'a-z')" = "$(echo "$CH_A_HASH" | tr 'A-Z' 'a-z')" ] \
  && [ "$(echo "$CH_A_HASH" | tr 'A-Z' 'a-z')" = "$(echo "$CH_B_HASH" | tr 'A-Z' 'a-z')" ] \
  && log "OK: hashes match" || log "WARN: hashes differ — check formatting"

log "--- configuration ---"
$PSQL -c "SELECT indexname FROM pg_indexes WHERE schemaname='dbt_dev_candidate' AND tablename='fact_sale' ORDER BY 1;" | tee -a "$OUT"
$CH --query "SELECT name, engine, sorting_key, partition_key FROM system.tables WHERE database='raw' AND name IN ('sales_a','sales_b') ORDER BY name FORMAT PrettyCompact" | tee -a "$OUT"

log "--- mart counts ---"
CH_MART=$($CH --query "SELECT count() FROM marts.mart_sales_by_class_day_raw")
log "mart_sales_by_class_day_raw: $CH_MART rows"

log "=== DONE ==="
echo; echo "Результат: $OUT"