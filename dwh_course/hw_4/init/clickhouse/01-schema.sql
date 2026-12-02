CREATE DATABASE IF NOT EXISTS raw;
CREATE DATABASE IF NOT EXISTS marts;


CREATE TABLE IF NOT EXISTS raw.sales_a (
    sales_id     UInt64,
    product_key  UInt64,
    customer_key UInt64,
    employee_key UInt64,
    sales_date   Date,
    quantity     UInt32,
    discount     Decimal(10,2),
    revenue      Decimal(18,4)
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(sales_date)
ORDER BY (sales_date, sales_id);

CREATE TABLE IF NOT EXISTS raw.sales_b (
    sales_id     UInt64,
    product_key  UInt64,
    customer_key UInt64,
    employee_key UInt64,
    sales_date   Date,
    quantity     UInt32,
    discount     Decimal(10,2),
    revenue      Decimal(18,4)
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(sales_date)
ORDER BY (customer_key, sales_date, sales_id);


CREATE TABLE IF NOT EXISTS raw.dim_product (
    product_key  UInt64,
    product_id   UInt64,
    product_name String,
    price        Decimal(10,2),
    class        String
)
ENGINE = MergeTree
ORDER BY product_key;


CREATE TABLE IF NOT EXISTS marts.mart_sales_by_class_day_raw (
    sales_date Date,
    class      String,
    revenue    SimpleAggregateFunction(sum, Decimal(38, 4)),
    quantity   SimpleAggregateFunction(sum, UInt64),
    sales_uniq AggregateFunction(uniqExact, UInt64)
)
ENGINE = AggregatingMergeTree
ORDER BY (sales_date, class);


CREATE MATERIALIZED VIEW IF NOT EXISTS marts.mv_sales_class_day
TO marts.mart_sales_by_class_day_raw AS
SELECT
    s.sales_date AS sales_date,
    p.class      AS class,
    sum(s.revenue)  AS revenue,
    sum(s.quantity) AS quantity,
    uniqExactState(s.sales_id) AS sales_uniq
FROM raw.sales_a AS s
JOIN raw.dim_product AS p USING (product_key)
GROUP BY s.sales_date, p.class;


CREATE VIEW IF NOT EXISTS marts.v_sales_class_day AS
SELECT
    sales_date,
    class,
    sum(revenue)  AS revenue,
    sum(quantity) AS quantity,
    uniqExactMerge(sales_uniq) AS sales_cnt
FROM marts.mart_sales_by_class_day_raw
GROUP BY sales_date, class;
