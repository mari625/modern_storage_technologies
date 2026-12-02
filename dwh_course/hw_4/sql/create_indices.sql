CREATE INDEX IF NOT EXISTS idx_fact_sale_customer_date
  ON dbt_dev_candidate.fact_sale (customer_key, sales_date);

CREATE INDEX IF NOT EXISTS idx_fact_sale_date
  ON dbt_dev_candidate.fact_sale (sales_date);

CREATE INDEX IF NOT EXISTS idx_dim_product_key
  ON dbt_dev_candidate.dim_product (product_key);