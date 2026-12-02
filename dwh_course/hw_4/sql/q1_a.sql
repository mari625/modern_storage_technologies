SELECT
    formatDateTime(sales_date, '%Y-%m-%d') AS sales_date,
    class AS class,
    toString(uniqExact(sales_id)) AS sales_cnt,
    toDecimalString(sum(round(revenue, 2)), 2) AS revenue,
    toString(sum(quantity)) AS quantity
FROM raw.sales_a s JOIN raw.dim_product p USING (product_key)
WHERE customer_key = 61234
  AND sales_date >= '2018-03-01' AND sales_date < '2018-03-02'
GROUP BY sales_date, class
ORDER BY sales_date, class;