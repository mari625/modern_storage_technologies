EXPLAIN (ANALYZE, BUFFERS)
SELECT
    product_key,
    SUM(revenue)  AS total_revenue,
    COUNT(*)      AS cnt_sales
FROM dbt_dev_candidate.fact_sale
WHERE sales_date = '2018-03-01'
  AND product_key = 200
GROUP BY product_key;