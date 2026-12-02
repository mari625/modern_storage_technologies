CREATE TABLE IF NOT EXISTS public.published_sales (
    sales_date      DATE          NOT NULL,
    product_class   TEXT          NOT NULL,
    total_revenue   NUMERIC(12,2) NOT NULL,
    total_quantity  INTEGER       NOT NULL,
    sales_count     INTEGER       NOT NULL,
    avg_discount    NUMERIC(10,4),
    published_at    TIMESTAMP     NOT NULL DEFAULT NOW(),
    PRIMARY KEY (sales_date, product_class)
);