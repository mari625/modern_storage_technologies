{{ config(materialized='view') }}

SELECT
    "ProductID"    AS product_id,
    "ProductName"  AS product_name,
    "Price"::numeric(10,2) AS price,
    "Class"        AS class
FROM {{ source('raw', 'products') }}