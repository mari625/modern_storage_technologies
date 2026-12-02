SELECT
    sales_date,
    class,
    sum(revenue) AS revenue,
    sum(quantity) AS quantity,
    uniqExactMerge(sales_uniq) AS sales_cnt
FROM marts.mart_sales_by_class_day_raw
WHERE sales_date = '2018-03-01'
GROUP BY sales_date, class
ORDER BY sales_date, class
FORMAT PrettyCompact;