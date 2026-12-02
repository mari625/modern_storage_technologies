{{ config(materialized='table', enabled=var('run_experiments_second_source', false)) }}

SELECT
    'source_a'              AS source_system,
    "SalesID"               AS sales_id,
    "CustomerID"            AS customer_id,
    "ProductID"             AS product_id,
    "SalesPersonID"         AS salesperson_id,
    "SalesDate"::date       AS sales_date,
    "Quantity"::int         AS quantity,
    "Discount"::numeric(10,2) AS discount
FROM {{ source('raw', 'sales') }}
WHERE "SalesID" = 911287

UNION ALL

SELECT
    source_system,
    "SalesID"::int,
    "CustomerID"::int,
    "ProductID"::int,
    "SalesPersonID"::int,
    "SalesDate"::date,
    "Quantity"::int,
    "Discount"::numeric(10,2)
FROM {{ source('raw', 'sales_second_source') }}