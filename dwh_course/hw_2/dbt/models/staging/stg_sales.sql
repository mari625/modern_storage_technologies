{{ config(materialized='view') }}

SELECT
    sales_id,
    product_id,
    customer_id,
    employee_id,
    sales_date,
    quantity,
    discount
FROM (
    SELECT
        "SalesID"        AS sales_id,
        "ProductID"      AS product_id,
        "CustomerID"     AS customer_id,
        "SalesPersonID"  AS employee_id,
        "SalesDate"::date AS sales_date,
        "Quantity"::int  AS quantity,
        "Discount"::numeric(10,2) AS discount,
        ROW_NUMBER() OVER (
            PARTITION BY "SalesID"
            ORDER BY "SalesDate" DESC
        ) AS rn
    FROM {{ source('raw', 'sales') }}
) t
WHERE rn = 1