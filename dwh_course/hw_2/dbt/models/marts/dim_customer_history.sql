{{ config(materialized='table', enabled=var('run_experiments_overlap', false)) }}

SELECT
    customer_id,
    attribute,
    value,
    valid_from,
    valid_to
FROM raw.customer_history_synthetic