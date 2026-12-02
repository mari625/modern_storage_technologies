{{ config(materialized='table') }}

SELECT
    ROW_NUMBER() OVER (ORDER BY employee_id) AS employee_key,
    employee_id,
    first_name,
    middle_initial,
    last_name,
    birthdate,
    gender
FROM {{ ref('stg_employees') }}