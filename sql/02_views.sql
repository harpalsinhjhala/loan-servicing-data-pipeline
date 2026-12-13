-- Reporting marts on top of the star schema (what a Power BI model or analyst would read).

-- Portfolio health by month, product and state. NPA follows the RBI rule: overdue for more than 90 days.
CREATE OR REPLACE VIEW gold.v_portfolio_monthly AS
SELECT
    p.period_key,
    p.period,
    p.fiscal_year,
    l.product,
    l.product_group,
    l.branch_state,
    count(*)                                                          AS active_loans,
    sum(f.outstanding_principal)                                      AS outstanding,
    coalesce(sum(f.outstanding_principal) FILTER (WHERE f.is_npa), 0) AS gnpa_outstanding,
    count(*) FILTER (WHERE f.asset_class LIKE 'SMA%')                 AS sma_loans,
    count(*) FILTER (WHERE f.is_npa)                                  AS npa_loans,
    sum(f.emi_due)                                                    AS emi_due,
    sum(f.amount_paid)                                                AS amount_paid
FROM gold.fact_loan_monthly f
JOIN gold.dim_loan   l ON l.loan_sk = f.loan_sk
JOIN gold.dim_period p ON p.period_key = f.period_key
GROUP BY ALL;

-- One line per month: the numbers a credit-risk head asks for first.
CREATE OR REPLACE VIEW gold.v_portfolio_summary AS
SELECT
    period_key,
    period,
    fiscal_year,
    sum(active_loans)                                                          AS active_loans,
    round(sum(outstanding) / 1e7, 2)                                           AS outstanding_cr,
    round(sum(gnpa_outstanding) / 1e7, 2)                                      AS gnpa_cr,
    round(100 * sum(gnpa_outstanding) / nullif(sum(outstanding), 0), 2)        AS gnpa_pct,
    sum(sma_loans)                                                             AS sma_loans,
    sum(npa_loans)                                                             AS npa_loans,
    round(100 * sum(amount_paid) / nullif(sum(emi_due), 0), 1)                 AS collection_efficiency_pct
FROM gold.v_portfolio_monthly
GROUP BY ALL;

-- Roll rates: where did last month's loans in each asset class end up this month?
CREATE OR REPLACE VIEW gold.v_roll_rate AS
WITH moves AS (
    SELECT cur.period_key, prev.asset_class AS from_class, cur.asset_class AS to_class
    FROM gold.fact_loan_monthly cur
    JOIN gold.dim_period p          ON p.period_key = cur.period_key
    JOIN gold.fact_loan_monthly prev ON prev.loan_sk = cur.loan_sk AND prev.period_key = p.prev_period_key
)
SELECT
    period_key,
    from_class,
    to_class,
    count(*) AS loans,
    round(100.0 * count(*) / sum(count(*)) OVER (PARTITION BY period_key, from_class), 2) AS pct_of_from_class
FROM moves
GROUP BY period_key, from_class, to_class;

-- Latest data-quality result per period and check.
CREATE OR REPLACE VIEW meta.v_dq_latest AS
SELECT *
FROM meta.dq_results
QUALIFY row_number() OVER (PARTITION BY period, layer, check_name, entity ORDER BY run_id DESC) = 1;
