#!/usr/bin/env bash
set -euo pipefail

COMPOSE="docker compose -f docker-compose.yml"
PSQL="$COMPOSE exec -T postgres psql -U hse2026 -d dwh -t -A"
CH="$COMPOSE exec -T clickhouse clickhouse-client --user hse2026 --password hse2026"

mkdir -p results/plans
OUT=results/measurements.csv
echo "profile,system,run,time_ms,read_rows,read_bytes" > "$OUT"

run_pg() {
    local profile=$1 sql_file=$2
    local sql
    sql=$(cat "$sql_file")
    for i in 1 2 3 4 5; do
        local json time_ms
        json=$($PSQL -c "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) $sql")
        time_ms=$(echo "$json" | grep -oP '"Execution Time":\s*\K[0-9.]+' | head -1 || echo "")
        echo "$profile,pg,$i,$time_ms,," >> "$OUT"
    done
    $PSQL -c "EXPLAIN (ANALYZE, BUFFERS) $sql" > "results/plans/${profile}_pg.txt"
}

run_ch() {
    local profile=$1 system=$2 sql_file=$3
    local sql
    sql=$(tr '\n' ' ' < "$sql_file" \
        | sed -E 's/;[[:space:]]*$//' \
        | sed -E 's/[[:space:]]+/ /g')
    for i in 1 2 3 4 5; do
        local qid="bench_${profile}_${system}_${i}_$(date +%s%N)"
        $CH --query_id "$qid" \
            --max_threads=2 \
            --use_query_cache=0 \
            --use_uncompressed_cache=0 \
            --query "$sql" > /dev/null
        $CH --query "SYSTEM FLUSH LOGS"
        local row t r b
        row=$($CH --query "SELECT query_duration_ms, read_rows, read_bytes FROM system.query_log WHERE type='QueryFinish' AND query_id='$qid' LIMIT 1")
        t=$(echo "$row" | awk '{print $1}')
        r=$(echo "$row" | awk '{print $2}')
        b=$(echo "$row" | awk '{print $3}')
        echo "$profile,$system,$i,$t,$r,$b" >> "$OUT"
    done
    $CH --query "EXPLAIN indexes = 1 $sql FORMAT TSVRaw" > "results/plans/${profile}_${system}.txt"
}


echo "== Прогрев =="
$PSQL -c "$(cat sql/q1_pg.sql)" > /dev/null
$PSQL -c "$(cat sql/q2_pg.sql)" > /dev/null
$CH --query "$(sed -e 's/;[[:space:]]*$//' sql/q1_a.sql)" > /dev/null
$CH --query "$(sed -e 's/;[[:space:]]*$//' sql/q1_b.sql)" > /dev/null
$CH --query "$(sed -e 's/;[[:space:]]*$//' sql/q2_a.sql)" > /dev/null
$CH --query "$(sed -e 's/;[[:space:]]*$//' sql/q2_b.sql)" > /dev/null

echo "== Q1 =="
run_pg  q1 sql/q1_pg.sql
run_ch  q1 sales_a sql/q1_a.sql
run_ch  q1 sales_b sql/q1_b.sql

echo "== Q2 =="
run_pg  q2 sql/q2_pg.sql
run_ch  q2 sales_a sql/q2_a.sql
run_ch  q2 sales_b sql/q2_b.sql

echo "== DONE: $OUT =="