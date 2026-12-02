DELETE FROM checks.snapshot
WHERE stage = 'default' AND query_kind = 'narrow';

INSERT INTO checks.snapshot (stage, query_kind, product_key, total_revenue, cnt)
SELECT
    'default' AS stage,
    'narrow'       AS query_kind,
    product_key,
    SUM(revenue)   AS total_revenue,
    COUNT(*)       AS cnt
FROM dbt_dev_candidate.fact_sale
WHERE sales_date = '2018-03-01' AND product_key = 200
GROUP BY product_key;