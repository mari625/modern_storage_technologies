SELECT
    to_char(sales_date, 'YYYY-MM-DD') AS sales_date,
    class::text AS class,
    count(DISTINCT sales_id)::text AS sales_cnt,
    sum(round(revenue::numeric, 2))::text AS revenue,
    sum(quantity)::text AS quantity
FROM dbt_dev_candidate.fact_sale s
JOIN dbt_dev_candidate.dim_product p USING (product_key)
WHERE customer_key = 61234
  AND sales_date >= '2018-03-01' AND sales_date < '2018-03-02'
GROUP BY sales_date, class
ORDER BY sales_date, class;