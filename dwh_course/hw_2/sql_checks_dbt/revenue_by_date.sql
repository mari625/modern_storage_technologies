SELECT
    sales_date,
    SUM(total_revenue) AS revenue
FROM dbt_dev_candidate.mart_sales_by_class_day
GROUP BY sales_date
ORDER BY sales_date;