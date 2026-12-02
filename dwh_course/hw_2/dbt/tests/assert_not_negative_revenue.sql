SELECT *
FROM {{ ref('fact_sale') }}
WHERE revenue < 0