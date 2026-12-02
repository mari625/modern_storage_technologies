{{ config(materialized='view') }}

SELECT
    "EmployeeID"     AS employee_id,
    "FirstName"      AS first_name,
    "MiddleInitial"  AS middle_initial,
    "LastName"       AS last_name,
    "BirthDate"::date AS birthdate,
    "Gender"         AS gender
FROM {{ source('raw', 'employees') }}