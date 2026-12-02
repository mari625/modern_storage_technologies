(SELECT product_key, total_revenue, cnt
FROM checks.snapshot WHERE stage = 'default' AND query_kind = 'narrow'

EXCEPT ALL

SELECT product_key, total_revenue, cnt
FROM checks.snapshot WHERE stage = 'partition' AND query_kind = 'narrow')

UNION ALL

(SELECT product_key, total_revenue, cnt
FROM checks.snapshot WHERE stage = 'partition' AND query_kind = 'narrow'

EXCEPT ALL

SELECT product_key, total_revenue, cnt
FROM checks.snapshot WHERE stage = 'default' AND query_kind = 'narrow');