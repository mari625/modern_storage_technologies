{{ config(materialized='table') }}

SELECT
    f.sales_date,
    p.class                          AS product_class,
    SUM(f.revenue)                   AS total_revenue,
    SUM(f.quantity)                  AS total_quantity,
    COUNT(DISTINCT f.sales_id)       AS sales_count,
    AVG(f.discount)                  AS avg_discount
FROM {{ ref('fact_sale') }} f
LEFT JOIN {{ ref('dim_product') }} p ON f.product_key = p.product_key
WHERE p.class IS NOT NULL
GROUP BY f.sales_date, p.class
ORDER BY f.sales_date, p.class