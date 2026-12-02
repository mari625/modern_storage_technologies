SELECT
    product_class,
    SUM(total_revenue) AS revenue
FROM dbt_dev_candidate.mart_sales_by_class_day
GROUP BY product_class
ORDER BY revenue DESC;