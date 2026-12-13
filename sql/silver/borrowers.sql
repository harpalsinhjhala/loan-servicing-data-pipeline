-- Bronze -> Silver: borrowers (CDC extract) for one period.
-- Latest delivery wins: only the newest file for the period is read.
-- Each row gets the first rule it breaks as its reject reason, or NULL if clean.

CREATE OR REPLACE TEMP TABLE _stg_borrowers AS
WITH src AS (
    SELECT
        r.*,
        nullif(trim(r.borrower_id), '')              AS c_borrower_id,
        nullif(trim(r.city), '')                     AS c_city,
        nullif(trim(r.state), '')                    AS c_state,
        nullif(trim(r.employment_type), '')          AS c_employment_type,
        TRY_CAST(r.annual_income AS DECIMAL(14,2))   AS c_annual_income,
        TRY_CAST(r.credit_score AS INTEGER)          AS c_credit_score,
        TRY_CAST(r.updated_at AS DATE)               AS c_updated_at
    FROM bronze.borrowers_raw r
    WHERE r._file_id = (SELECT max(file_id) FROM meta.file_manifest WHERE period = $period AND entity = 'borrowers')
),
rules AS (
    SELECT *,
        CASE
            WHEN c_borrower_id IS NULL                                            THEN 'missing_borrower_id'
            WHEN c_city IS NULL OR c_state IS NULL                                THEN 'missing_location'
            WHEN c_employment_type IS NULL                                        THEN 'missing_employment_type'
            WHEN c_annual_income IS NULL OR c_annual_income <= 0                  THEN 'invalid_income'
            WHEN c_credit_score IS NULL OR c_credit_score NOT BETWEEN 300 AND 900 THEN 'credit_score_out_of_range'
            WHEN c_updated_at IS NULL                                             THEN 'invalid_date'
            WHEN c_updated_at > $period_end                                       THEN 'future_dated'
        END AS rule_reason
    FROM src
),
ranked AS (
    -- the same borrower twice in one extract: keep the latest version
    SELECT *,
        row_number() OVER (PARTITION BY c_borrower_id, rule_reason IS NULL
                           ORDER BY c_updated_at DESC, _row_num DESC) AS rn
    FROM rules
)
SELECT *,
    coalesce(rule_reason, CASE WHEN rn > 1 THEN 'superseded_in_batch' END) AS reason
FROM ranked;

DELETE FROM silver.borrowers WHERE _period = $period;

INSERT INTO silver.borrowers
SELECT c_borrower_id, c_city, c_state, c_employment_type, c_annual_income, c_credit_score, c_updated_at,
       $period, _file_id
FROM _stg_borrowers
WHERE reason IS NULL;

DELETE FROM silver.quarantine WHERE period = $period AND entity = 'borrowers';

INSERT INTO silver.quarantine
SELECT $period, 'borrowers', _file_id, _row_num, reason,
       to_json({'borrower_id': borrower_id, 'city': city, 'state': state, 'employment_type': employment_type,
                'annual_income': annual_income, 'credit_score': credit_score, 'updated_at': updated_at})
FROM _stg_borrowers
WHERE reason IS NOT NULL;
