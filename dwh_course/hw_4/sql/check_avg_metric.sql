SELECT 'mart' AS src, sum(revenue) / sum(sales_cnt) AS avg_rev
FROM (
    SELECT sum(revenue) AS revenue, uniqExactMerge(sales_uniq) AS sales_cnt
    FROM marts.mart_sales_by_class_day_raw
    GROUP BY sales_date, class
)
UNION ALL
SELECT 'raw', sum(revenue) / uniqExact(sales_id)
FROM raw.sales_a
FORMAT PrettyCompact;