INSERT INTO marts.mart_sales_by_class_day_raw
SELECT
    s.sales_date,
    p.class,
    sum(s.revenue),
    sum(s.quantity),
    uniqExactState(s.sales_id)
FROM raw.sales_a AS s
JOIN raw.dim_product AS p USING (product_key)
GROUP BY s.sales_date, p.class;