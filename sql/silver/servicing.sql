-- Bronze -> Silver: the month-end loan tape for one period.

CREATE OR REPLACE TEMP TABLE _stg_servicing AS
WITH src AS (
    SELECT
        r.*,
        nullif(trim(r.as_of_month), '')                     AS c_period,
        nullif(trim(r.loan_id), '')                         AS c_loan_id,
        TRY_CAST(r.emi_due AS DECIMAL(14,2))                AS c_emi_due,
        TRY_CAST(r.amount_paid AS DECIMAL(14,2))            AS c_amount_paid,
        TRY_CAST(r.outstanding_principal AS DECIMAL(16,2))  AS c_outstanding,
        TRY_CAST(r.days_past_due AS INTEGER)                AS c_dpd
    FROM bronze.servicing_raw r
    WHERE r._file_id = (SELECT max(file_id) FROM meta.file_manifest WHERE period = $period AND entity = 'servicing')
),
known_loans AS (
    SELECT DISTINCT loan_id FROM silver.loans WHERE _period <= $period
),
rules AS (
    SELECT s.*,
        CASE
            WHEN s.c_loan_id IS NULL                                               THEN 'missing_loan_id'
            WHEN s.c_period IS DISTINCT FROM $period                               THEN 'period_mismatch'
            WHEN s.c_emi_due IS NULL OR s.c_amount_paid IS NULL
                 OR s.c_outstanding IS NULL OR s.c_dpd IS NULL                     THEN 'invalid_number'
            WHEN s.c_emi_due < 0 OR s.c_amount_paid < 0
                 OR s.c_outstanding < 0 OR s.c_dpd < 0                             THEN 'negative_value'
            WHEN kl.loan_id IS NULL                                                THEN 'unknown_loan'
        END AS rule_reason
    FROM src s
    LEFT JOIN known_loans kl ON kl.loan_id = s.c_loan_id
),
ranked AS (
    SELECT *,
        row_number() OVER (PARTITION BY c_loan_id, rule_reason IS NULL ORDER BY _row_num) AS rn
    FROM rules
)
SELECT *,
    coalesce(rule_reason, CASE WHEN rn > 1 THEN 'duplicate_key' END) AS reason
FROM ranked;

DELETE FROM silver.servicing WHERE period = $period;

INSERT INTO silver.servicing
SELECT $period, c_loan_id, c_emi_due, c_amount_paid, c_outstanding, c_dpd, _file_id
FROM _stg_servicing
WHERE reason IS NULL;

DELETE FROM silver.quarantine WHERE period = $period AND entity = 'servicing';

INSERT INTO silver.quarantine
SELECT $period, 'servicing', _file_id, _row_num, reason,
       to_json({'as_of_month': as_of_month, 'loan_id': loan_id, 'emi_due': emi_due, 'amount_paid': amount_paid,
                'outstanding_principal': outstanding_principal, 'days_past_due': days_past_due})
FROM _stg_servicing
WHERE reason IS NOT NULL;
