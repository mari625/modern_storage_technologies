\timing on
CREATE INDEX idx_fact_sale_part_date_product
ON dbt_dev_candidate.fact_sale_partitioned (sales_date, product_key);
\timing off