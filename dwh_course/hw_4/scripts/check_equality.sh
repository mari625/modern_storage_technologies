#!/usr/bin/env bash
set -euo pipefail

COMPOSE="docker compose -f docker-compose.yml"
PSQL="$COMPOSE exec -T postgres psql -U hse2026 -d dwh -t -A"
CH="$COMPOSE exec -T clickhouse clickhouse-client --user hse2026 --password hse2026"

mkdir -p results
normalize() {
    tr -d '\r' \
    | tr '\t' '|' \
    | sed -E 's/ *\| */|/g'
}

compare_strict() {
    local left=$1 right=$2 label=$3
    if diff -q "$left" "$right" > /dev/null; then
        echo "OK: $label (strict equality)"
    else
        echo "FAIL: $label"
        diff "$left" "$right" | head -20
        exit 1
    fi
}

run_pair() {
    local profile=$1
    local pg_file=$2
    local ch_a_file=$3
    local ch_b_file=$4

    $PSQL < "$pg_file" | normalize | sort > "results/${profile}_pg.tsv"
    $CH --multiquery < "$ch_a_file" | normalize | sort > "results/${profile}_a.tsv"
    $CH --multiquery < "$ch_b_file" | normalize | sort > "results/${profile}_b.tsv"

    compare_strict "results/${profile}_pg.tsv" "results/${profile}_a.tsv" "${profile} PG vs CH A"
    compare_strict "results/${profile}_pg.tsv" "results/${profile}_b.tsv" "${profile} PG vs CH B"
}

echo "== Q1: PG vs CH A vs CH B =="
run_pair q1 sql/q1_pg.sql sql/q1_a.sql sql/q1_b.sql

echo "== Q2: PG vs CH A vs CH B =="
run_pair q2 sql/q2_pg.sql sql/q2_a.sql sql/q2_b.sql

echo "== DONE =="