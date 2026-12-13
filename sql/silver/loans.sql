-- Bronze -> Silver: loans originated in one period (the first period carries the back book).

CREATE OR REPLACE TEMP TABLE _stg_loans AS
WITH src AS (
    SELECT
        r.*,
        nullif(trim(r.loan_id), '')                    AS c_loan_id,
        nullif(trim(r.borrower_id), '')                AS c_borrower_id,
        nullif(trim(r.product), '')                    AS c_product,
        TRY_CAST(r.sanction_amount AS DECIMAL(14,2))   AS c_sanction_amount,
        TRY_CAST(r.interest_rate AS DECIMAL(5,2))      AS c_interest_rate,
        TRY_CAST(r.tenure_months AS INTEGER)           AS c_tenure_months,
        TRY_CAST(r.origination_date AS DATE)           AS c_origination_date,
        nullif(trim(r.branch_state), '')               AS c_branch_state
    FROM bronze.loans_raw r
    WHERE r._file_id = (SELECT max(file_id) FROM meta.file_manifest WHERE period = $period AND entity = 'loans')
),
known_borrowers AS (
    SELECT DISTINCT borrower_id FROM silver.borrowers WHERE _period <= $period
),
loaded_loans AS (
    SELECT DISTINCT loan_id FROM silver.loans WHERE _period < $period
),
rules AS (
    SELECT s.*,
        CASE
            WHEN s.c_loan_id IS NULL                                        THEN 'missing_loan_id'
            WHEN s.c_borrower_id IS NULL                                    THEN 'missing_borrower_id'
            WHEN s.c_product NOT IN ('Home Loan', 'Loan Against Property', 'Auto Loan', 'Personal Loan')
                 OR s.c_product IS NULL                                     THEN 'unknown_product'
            WHEN s.c_sanction_amount IS NULL OR s.c_sanction_amount <= 0    THEN 'invalid_amount'
            WHEN s.c_interest_rate IS NULL OR s.c_interest_rate NOT BETWEEN 1 AND 36
                                                                            THEN 'interest_rate_out_of_range'
            WHEN s.c_tenure_months IS NULL OR s.c_tenure_months NOT BETWEEN 6 AND 360
                                                                            THEN 'invalid_tenure'
            WHEN s.c_origination_date IS NULL                               THEN 'invalid_date'
            WHEN s.c_origination_date > $period_end                         THEN 'future_dated'
            WHEN kb.borrower_id IS NULL                                     THEN 'unknown_borrower'
            WHEN ll.loan_id IS NOT NULL                                     THEN 'already_loaded'
        END AS rule_reason
    FROM src s
    LEFT JOIN known_borrowers kb ON kb.borrower_id = s.c_borrower_id
    LEFT JOIN loaded_loans    ll ON ll.loan_id = s.c_loan_id
),
ranked AS (
    SELECT *,
        row_number() OVER (PARTITION BY c_loan_id, rule_reason IS NULL ORDER BY _row_num) AS rn
    FROM rules
)
SELECT *,
    coalesce(rule_reason, CASE WHEN rn > 1 THEN 'duplicate_key' END) AS reason
FROM ranked;

DELETE FROM silver.loans WHERE _period = $period;

INSERT INTO silver.loans
SELECT c_loan_id, c_borrower_id, c_product, c_sanction_amount, c_interest_rate, c_tenure_months,
       c_origination_date, c_branch_state, $period, _file_id
FROM _stg_loans
WHERE reason IS NULL;

DELETE FROM silver.quarantine WHERE period = $period AND entity = 'loans';

INSERT INTO silver.quarantine
SELECT $period, 'loans', _file_id, _row_num, reason,
       to_json({'loan_id': loan_id, 'borrower_id': borrower_id, 'product': product,
                'sanction_amount': sanction_amount, 'interest_rate': interest_rate,
                'tenure_months': tenure_months, 'origination_date': origination_date,
                'branch_state': branch_state})
FROM _stg_loans
WHERE reason IS NOT NULL;
