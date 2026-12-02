{{ config(materialized='table') }}

SELECT
    s.sales_id,
    p.product_key,
    c.customer_key,
    e.employee_key,
    s.sales_date,
    s.quantity,
    s.discount,
    ROUND(s.quantity * p.price * (1 - s.discount), 2) AS revenue
FROM {{ ref('stg_sales') }} s
LEFT JOIN {{ ref('dim_product') }}  p ON s.product_id  = p.product_id
LEFT JOIN {{ ref('dim_customer') }} c ON s.customer_id = c.customer_id
LEFT JOIN {{ ref('dim_employee') }} e ON s.employee_id = e.employee_id