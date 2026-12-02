DROP TABLE IF EXISTS dbt_dev_candidate.fact_sale_partitioned CASCADE;

CREATE TABLE dbt_dev_candidate.fact_sale_partitioned (
    sales_id     integer       NOT NULL,
    product_key  integer       NOT NULL,
    customer_key integer       NOT NULL,
    employee_key integer       NOT NULL,
    sales_date   date          NOT NULL,
    quantity     integer       NOT NULL,
    discount     numeric(4,2)  NOT NULL,
    revenue      numeric(12,2) NOT NULL
) PARTITION BY RANGE (sales_date);

CREATE TABLE dbt_dev_candidate.fact_sale_p2018_03_01
    PARTITION OF dbt_dev_candidate.fact_sale_partitioned
    FOR VALUES FROM ('2018-03-01') TO ('2018-03-02');

CREATE TABLE dbt_dev_candidate.fact_sale_p2018_03_02
    PARTITION OF dbt_dev_candidate.fact_sale_partitioned
    FOR VALUES FROM ('2018-03-02') TO ('2018-03-03');

CREATE TABLE dbt_dev_candidate.fact_sale_p2018_03_03
    PARTITION OF dbt_dev_candidate.fact_sale_partitioned
    FOR VALUES FROM ('2018-03-03') TO ('2018-03-04');

CREATE TABLE dbt_dev_candidate.fact_sale_p2018_03_04
    PARTITION OF dbt_dev_candidate.fact_sale_partitioned
    FOR VALUES FROM ('2018-03-04') TO ('2018-03-05');

CREATE TABLE dbt_dev_candidate.fact_sale_p2018_03_05
    PARTITION OF dbt_dev_candidate.fact_sale_partitioned
    FOR VALUES FROM ('2018-03-05') TO ('2018-03-06');

CREATE TABLE dbt_dev_candidate.fact_sale_p2018_03_06
    PARTITION OF dbt_dev_candidate.fact_sale_partitioned
    FOR VALUES FROM ('2018-03-06') TO ('2018-03-07');

CREATE TABLE dbt_dev_candidate.fact_sale_p2018_03_07
    PARTITION OF dbt_dev_candidate.fact_sale_partitioned
    FOR VALUES FROM ('2018-03-07') TO ('2018-03-08');

INSERT INTO dbt_dev_candidate.fact_sale_partitioned
SELECT * FROM dbt_dev_candidate.fact_sale;