SELECT
    COUNT(*) FILTER (WHERE sales_date = '2018-03-01' AND product_key = 200) AS narrow_rows,
    COUNT(*) AS total_rows,
    ROUND(
        100.0 * COUNT(*) FILTER (WHERE sales_date = '2018-03-01' AND product_key = 200)
        / COUNT(*),
        4
    ) AS narrow_pct
FROM dbt_dev_candidate.fact_sale;

SELECT
    COUNT(*) FILTER (WHERE sales_date BETWEEN '2018-03-01' AND '2018-03-07') AS wide_rows,
    COUNT(*) AS total_rows,
    ROUND(
        100.0 * COUNT(*) FILTER (WHERE sales_date BETWEEN '2018-03-01' AND '2018-03-07')
        / COUNT(*),
        2
    ) AS wide_pct
FROM dbt_dev_candidate.fact_sale;