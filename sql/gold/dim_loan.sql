-- Silver -> Gold: loan dimension. Loan terms do not change after sanction, so new loans are appended.

INSERT INTO gold.dim_loan
SELECT
    (SELECT coalesce(max(loan_sk), 0) FROM gold.dim_loan) + row_number() OVER (ORDER BY s.loan_id),
    s.loan_id,
    s.borrower_id,
    s.product,
    CASE WHEN s.product = 'Personal Loan' THEN 'Unsecured' ELSE 'Secured' END,
    s.sanction_amount,
    s.interest_rate,
    s.tenure_months,
    s.origination_date,
    year(s.origination_date) * 100 + month(s.origination_date),
    s.branch_state
FROM silver.loans s
WHERE s._period = $period
  AND NOT EXISTS (SELECT 1 FROM gold.dim_loan d WHERE d.loan_id = s.loan_id);
