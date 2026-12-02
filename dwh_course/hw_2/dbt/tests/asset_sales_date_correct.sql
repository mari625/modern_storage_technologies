SELECT *
FROM {{ ref('fact_sale') }}
WHERE sales_date < '2018-03-01'
   OR sales_date > '2018-03-07'