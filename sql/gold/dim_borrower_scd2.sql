-- Silver -> Gold: borrower dimension as SCD Type 2.
-- A change to any tracked attribute closes the current version and opens a new one,
-- so a loan's month-end facts can join to the borrower as they were at that time.
-- Re-running a period is safe: an unchanged hash creates nothing.

CREATE OR REPLACE TEMP TABLE _chg_borrowers AS
SELECT
    s.*,
    CASE WHEN s.annual_income < 500000   THEN 'Below 5L'
         WHEN s.annual_income < 1000000  THEN '5L-10L'
         WHEN s.annual_income < 2500000  THEN '10L-25L'
         ELSE '25L+' END                                   AS income_band,
    CASE WHEN s.credit_score >= 750 THEN 'Prime (750+)'
         WHEN s.credit_score >= 700 THEN 'Near prime (700-749)'
         WHEN s.credit_score >= 650 THEN 'Subprime (650-699)'
         ELSE 'High risk (<650)' END                       AS credit_band,
    md5(concat_ws('|', s.city, s.state, s.employment_type, s.annual_income::VARCHAR, s.credit_score::VARCHAR)) AS row_hash
FROM silver.borrowers s
WHERE s._period = $period;

-- 1. close the current version of borrowers whose attributes changed
UPDATE gold.dim_borrower AS d
SET valid_to = c.updated_at,
    is_current = FALSE
FROM _chg_borrowers c
WHERE d.borrower_id = c.borrower_id
  AND d.is_current
  AND d.row_hash <> c.row_hash
  AND c.updated_at > d.valid_from;

-- 2. open a version for new borrowers and for the ones just closed
INSERT INTO gold.dim_borrower
SELECT
    (SELECT coalesce(max(borrower_sk), 0) FROM gold.dim_borrower) + row_number() OVER (ORDER BY c.borrower_id),
    c.borrower_id, c.city, c.state, c.employment_type, c.annual_income, c.income_band,
    c.credit_score, c.credit_band, c.row_hash,
    c.updated_at, DATE '9999-12-31', TRUE
FROM _chg_borrowers c
WHERE NOT EXISTS (
    SELECT 1 FROM gold.dim_borrower d WHERE d.borrower_id = c.borrower_id AND d.is_current
);
