SELECT
    (SELECT count()              FROM raw.sales_a) AS a_rows,
    (SELECT count()              FROM raw.sales_b) AS b_rows,
    (SELECT uniqExact(sales_id)  FROM raw.sales_a) AS a_uniq,
    (SELECT uniqExact(sales_id)  FROM raw.sales_b) AS b_uniq
FORMAT PrettyCompact;