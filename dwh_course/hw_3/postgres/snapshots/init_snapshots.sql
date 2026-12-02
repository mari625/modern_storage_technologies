CREATE SCHEMA IF NOT EXISTS checks;

DROP TABLE IF EXISTS checks.snapshot CASCADE;

CREATE TABLE checks.snapshot (
    stage        text        NOT NULL,
    query_kind   text        NOT NULL,
    product_key  integer,
    total_revenue numeric,
    cnt          bigint,
    created_at   timestamptz NOT NULL DEFAULT now()
);