{{ config(materialized='table') }}

SELECT
    ROW_NUMBER() OVER (ORDER BY product_id) AS product_key,
    product_id,
    product_name,
    price,
    class
FROM {{ ref('stg_products') }}