SELECT *
FROM {{ ref('fact_sale') }}
WHERE discount < 0 OR discount > 1