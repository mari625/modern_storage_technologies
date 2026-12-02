{{ config(materialized='view') }}

SELECT
    "CustomerID"     AS customer_id,
    "FirstName"      AS first_name,
    "MiddleInitial"  AS middle_initial,
    "LastName"       AS last_name,
    "Address"        AS address
FROM {{ source('raw', 'customers') }}