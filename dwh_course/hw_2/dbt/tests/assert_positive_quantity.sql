SELECT *
FROM {{ ref('fact_sale') }}
WHERE quantity <= 0