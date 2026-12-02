DROP INDEX IF EXISTS dbt_dev_candidate.idx_fact_sale_date_product;

\timing on
CREATE INDEX idx_fact_sale_date_product
ON dbt_dev_candidate.fact_sale (sales_date, product_key);
\timing off