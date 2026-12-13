# LinkedIn post: Loan Servicing Data Pipeline

**Attach (in this order):** `docs/architecture.png`, `docs/results.png`

Replace `https://github.com/harpalsinhjhala/loan-servicing-data-pipeline` once the repo is on GitHub.

---

Dashboards are only as good as the pipeline underneath them. So I built the pipeline. 🏦

**Loan Servicing Data Pipeline** takes a lender's monthly extracts (borrowers, loans, and the month-end loan tape)
and turns them into a credit-risk warehouse that reconciles every month.

The source files are messy on purpose: duplicate rows, blank keys, an 85% interest rate, bad dates, tape rows
for loans that don't exist, one file delivered twice, and a month where the source added a column and reordered
the file without notice.

What the pipeline does:
🔹 Bronze → Silver → Gold in DuckDB + SQL, loaded incrementally month by month
🔹 File manifest with SHA-256 checksums, so a re-sent file is skipped instead of doubling the numbers
🔹 Columns matched by name against a contract, so schema drift is flagged, not silently loaded
🔹 Bad rows go to quarantine with a reason. Bronze = Silver + Quarantine is checked every month, so nothing disappears
🔹 SCD Type 2 borrower dimension, with a point-in-time join so each month's facts see the borrower as they were then
🔹 RBI asset classes (SMA-0/1/2, NPA), GNPA %, roll rates and collection efficiency on Indian-FY periods
🔹 One transaction per month: if a quality check fails, the whole month rolls back
🔹 Idempotent: rerun it and nothing changes. A full refresh from Bronze rebuilds identical Gold
🔹 8 end-to-end tests and GitHub Actions CI on every push

12 months, about 87K raw rows, 1,248 rows quarantined with a reason, 181 data-quality checks, 0 failures. About 7 seconds on a laptop.

The README maps each piece to Azure (ADLS, ADF, Databricks Delta MERGE). The design is the same; DuckDB just makes it free to run and easy to review.

This comes from my day job. I've spent years on BFSI data (mortgage servicing analytics, insurance reporting for a
MENA insurer, brokerage), and the hardest part was never the dashboard. It was trusting the numbers underneath it.

💻 Code: https://github.com/harpalsinhjhala/loan-servicing-data-pipeline

Synthetic data from a seeded simulator. No real lender's data is used.

#DataEngineering #SQL #Python #DuckDB #ETL #DataQuality #BFSI #CreditRisk #DataWarehouse #OpenToWork
