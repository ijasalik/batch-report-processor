CREATE TABLE sales_summary (
    id             BIGSERIAL PRIMARY KEY,
    transaction_id VARCHAR(100) NOT NULL UNIQUE,
    product_id     VARCHAR(100),
    product_name   VARCHAR(255),
    quantity       INT,
    unit_price     NUMERIC(10,2),
    gross_amount   NUMERIC(12,2),
    tax_amount     NUMERIC(12,2),
    net_amount     NUMERIC(12,2),
    sale_date      DATE,
    region_code    VARCHAR(20),
    agent_id       VARCHAR(100),
    processed_at   TIMESTAMP DEFAULT NOW()
);

CREATE INDEX idx_sales_summary_date        ON sales_summary(sale_date);
CREATE INDEX idx_sales_summary_region      ON sales_summary(region_code);
CREATE INDEX idx_sales_summary_transaction ON sales_summary(transaction_id);

CREATE TABLE skip_log (
    id            BIGSERIAL PRIMARY KEY,
    job_name      VARCHAR(100),
    step_name     VARCHAR(100),
    phase         VARCHAR(20),
    record_id     VARCHAR(100),
    error_message TEXT,
    skipped_at    TIMESTAMP DEFAULT NOW()
);
