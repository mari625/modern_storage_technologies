SELECT
    f.sales_id,
    f.revenue                                        AS actual_revenue,
    f.quantity * p.price * (1 - f.discount)          AS expected_revenue
FROM {{ ref('fact_sale') }} f
LEFT JOIN {{ ref('dim_product') }} p
    ON f.product_key = p.product_key
WHERE ABS(f.revenue - (f.quantity * p.price * (1 - f.discount))) > 0.01