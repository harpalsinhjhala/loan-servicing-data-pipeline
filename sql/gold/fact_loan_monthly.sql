-- Silver -> Gold: month-end loan fact. Delete-then-insert by period makes reruns idempotent.
-- The borrower join is point-in-time: the SCD2 version valid on the period's last day.
-- LEFT JOINs on purpose: a missing key shows up as NULL and fails a DQ check instead of
-- silently dropping the row.

DELETE FROM gold.fact_loan_monthly WHERE period_key = $period_key;

INSERT INTO gold.fact_loan_monthly
SELECT
    $period_key,
    l.loan_sk,
    b.borrower_sk,
    s.emi_due,
    s.amount_paid,
    s.outstanding_principal,
    s.days_past_due,
    -- RBI asset classification (SMA = special mention account)
    CASE WHEN s.days_past_due = 0  THEN 'Standard'
         WHEN s.days_past_due <= 30 THEN 'SMA-0'
         WHEN s.days_past_due <= 60 THEN 'SMA-1'
         WHEN s.days_past_due <= 90 THEN 'SMA-2'
         ELSE 'NPA' END,
    s.days_past_due > 90,
    $run_id
FROM silver.servicing s
LEFT JOIN gold.dim_loan l
       ON l.loan_id = s.loan_id
LEFT JOIN gold.dim_borrower b
       ON b.borrower_id = l.borrower_id
      AND $period_end >= b.valid_from
      AND $period_end <  b.valid_to
WHERE s.period = $period;
