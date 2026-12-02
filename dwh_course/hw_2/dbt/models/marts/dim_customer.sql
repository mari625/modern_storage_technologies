{{ config(materialized='table') }}

SELECT
    ROW_NUMBER() OVER (ORDER BY customer_id) AS customer_key,
    customer_id,
    first_name,
    middle_initial,
    last_name,
    address
FROM {{ ref('stg_customers') }}