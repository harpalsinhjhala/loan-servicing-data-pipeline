-- Control tables and the raw (Bronze) layer.
-- Bronze keeps every delivered row exactly as received (all text) plus lineage columns,
-- so Silver and Gold can always be rebuilt from it.

CREATE SCHEMA IF NOT EXISTS meta;
CREATE SCHEMA IF NOT EXISTS bronze;

CREATE TABLE IF NOT EXISTS meta.file_manifest (
    file_id      INTEGER PRIMARY KEY,
    run_id       INTEGER,
    period       VARCHAR,
    entity       VARCHAR,
    file_name    VARCHAR,
    checksum     VARCHAR,
    row_count    INTEGER,
    ingested_at  TIMESTAMP
);

CREATE TABLE IF NOT EXISTS meta.pipeline_runs (
    run_id            INTEGER,
    period            VARCHAR,
    mode              VARCHAR,
    status            VARCHAR,
    started_at        TIMESTAMP,
    finished_at       TIMESTAMP,
    files_loaded      INTEGER,
    rows_bronze       INTEGER,
    rows_silver       INTEGER,
    rows_quarantined  INTEGER,
    rows_fact         INTEGER,
    message           VARCHAR
);

CREATE TABLE IF NOT EXISTS meta.dq_results (
    run_id       INTEGER,
    period       VARCHAR,
    layer        VARCHAR,
    check_name   VARCHAR,
    entity       VARCHAR,
    status       VARCHAR,
    failed_rows  BIGINT,
    rule         VARCHAR,
    details      VARCHAR,
    checked_at   TIMESTAMP
);

CREATE TABLE IF NOT EXISTS bronze.borrowers_raw (
    borrower_id VARCHAR, city VARCHAR, state VARCHAR, employment_type VARCHAR,
    annual_income VARCHAR, credit_score VARCHAR, updated_at VARCHAR,
    _file_id INTEGER, _row_num BIGINT, _period VARCHAR, _ingested_at TIMESTAMP
);

CREATE TABLE IF NOT EXISTS bronze.loans_raw (
    loan_id VARCHAR, borrower_id VARCHAR, product VARCHAR, sanction_amount VARCHAR,
    interest_rate VARCHAR, tenure_months VARCHAR, origination_date VARCHAR, branch_state VARCHAR,
    _file_id INTEGER, _row_num BIGINT, _period VARCHAR, _ingested_at TIMESTAMP
);

CREATE TABLE IF NOT EXISTS bronze.servicing_raw (
    as_of_month VARCHAR, loan_id VARCHAR, emi_due VARCHAR, amount_paid VARCHAR,
    outstanding_principal VARCHAR, days_past_due VARCHAR,
    _file_id INTEGER, _row_num BIGINT, _period VARCHAR, _ingested_at TIMESTAMP
);
