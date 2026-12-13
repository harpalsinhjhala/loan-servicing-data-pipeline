-- Silver (typed, validated, deduplicated) and Gold (star schema) tables.
-- A full refresh drops both schemas and recreates them from this file.

CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS gold;

CREATE TABLE IF NOT EXISTS silver.borrowers (
    borrower_id      VARCHAR,
    city             VARCHAR,
    state            VARCHAR,
    employment_type  VARCHAR,
    annual_income    DECIMAL(14,2),
    credit_score     INTEGER,
    updated_at       DATE,
    _period          VARCHAR,
    _file_id         INTEGER
);

CREATE TABLE IF NOT EXISTS silver.loans (
    loan_id           VARCHAR,
    borrower_id       VARCHAR,
    product           VARCHAR,
    sanction_amount   DECIMAL(14,2),
    interest_rate     DECIMAL(5,2),
    tenure_months     INTEGER,
    origination_date  DATE,
    branch_state      VARCHAR,
    _period           VARCHAR,
    _file_id          INTEGER
);

CREATE TABLE IF NOT EXISTS silver.servicing (
    period                 VARCHAR,
    loan_id                VARCHAR,
    emi_due                DECIMAL(14,2),
    amount_paid            DECIMAL(14,2),
    outstanding_principal  DECIMAL(16,2),
    days_past_due          INTEGER,
    _file_id               INTEGER
);

-- Rows that failed a rule. Nothing is dropped silently: every Bronze row ends up
-- either in Silver or here, with the reason and the original record.
CREATE TABLE IF NOT EXISTS silver.quarantine (
    period    VARCHAR,
    entity    VARCHAR,
    file_id   INTEGER,
    row_num   BIGINT,
    reason    VARCHAR,
    record    VARCHAR
);

CREATE TABLE IF NOT EXISTS gold.dim_period (
    period_key       INTEGER,
    period           VARCHAR,
    prev_period_key  INTEGER,
    period_start     DATE,
    period_end       DATE,
    year             INTEGER,
    month            INTEGER,
    month_name       VARCHAR,
    fiscal_year      VARCHAR,
    fiscal_quarter   VARCHAR
);

INSERT INTO gold.dim_period
SELECT
    year(d) * 100 + month(d),
    strftime(d, '%Y-%m'),
    year(d - INTERVAL 1 MONTH) * 100 + month(d - INTERVAL 1 MONTH),
    d::DATE,
    last_day(d)::DATE,
    year(d),
    month(d),
    strftime(d, '%b %Y'),
    -- Indian financial year runs April to March
    CASE WHEN month(d) >= 4 THEN 'FY' || year(d) || '-' || right((year(d) + 1)::VARCHAR, 2)
         ELSE 'FY' || (year(d) - 1) || '-' || right(year(d)::VARCHAR, 2) END,
    'Q' || ((month(d) + 8) % 12 // 3 + 1)
FROM generate_series(TIMESTAMP '2015-01-01', TIMESTAMP '2035-12-01', INTERVAL 1 MONTH) AS t(d)
WHERE NOT EXISTS (SELECT 1 FROM gold.dim_period);

-- SCD Type 2: a new row whenever a tracked attribute changes; valid_to is exclusive.
CREATE TABLE IF NOT EXISTS gold.dim_borrower (
    borrower_sk      BIGINT,
    borrower_id      VARCHAR,
    city             VARCHAR,
    state            VARCHAR,
    employment_type  VARCHAR,
    annual_income    DECIMAL(14,2),
    income_band      VARCHAR,
    credit_score     INTEGER,
    credit_band      VARCHAR,
    row_hash         VARCHAR,
    valid_from       DATE,
    valid_to         DATE,
    is_current       BOOLEAN
);

CREATE TABLE IF NOT EXISTS gold.dim_loan (
    loan_sk                 BIGINT,
    loan_id                 VARCHAR,
    borrower_id             VARCHAR,
    product                 VARCHAR,
    product_group           VARCHAR,
    sanction_amount         DECIMAL(14,2),
    interest_rate           DECIMAL(5,2),
    tenure_months           INTEGER,
    origination_date        DATE,
    origination_period_key  INTEGER,
    branch_state            VARCHAR
);

-- Grain: one row per loan per month-end.
CREATE TABLE IF NOT EXISTS gold.fact_loan_monthly (
    period_key             INTEGER,
    loan_sk                BIGINT,
    borrower_sk            BIGINT,
    emi_due                DECIMAL(14,2),
    amount_paid            DECIMAL(14,2),
    outstanding_principal  DECIMAL(16,2),
    days_past_due          INTEGER,
    asset_class            VARCHAR,
    is_npa                 BOOLEAN,
    _run_id                INTEGER
);
