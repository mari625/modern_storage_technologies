EXPLAIN (ANALYZE, BUFFERS)
SELECT
    product_key,
    SUM(revenue)  AS total_revenue,
    COUNT(*)      AS cnt_sales
FROM dbt_dev_candidate.fact_sale
WHERE sales_date BETWEEN '2018-03-01' AND '2018-03-07'
GROUP BY product_key
ORDER BY total_revenue DESC;