# Loan Servicing Data Pipeline

*A data engineering portfolio project by Harpal Sinh Jhala.*

A batch pipeline that turns a lender's messy monthly extracts into a tested, auditable credit-risk warehouse:
**Bronze → Silver → Gold** in DuckDB, with incremental loads, SCD Type 2 history, quarantine of bad rows,
a data-quality gate, atomic monthly loads and CI on every push.

![Architecture](docs/architecture.png)

![Results](docs/results.png)

## The problem

A retail lender (home loans, LAP, auto and personal loans) sends three files every month:

| File | What it holds |
|---|---|
| `borrowers.csv` | CDC extract: new borrowers, plus borrowers whose city, income, job or credit score changed |
| `loans.csv` | loans originated that month (the first month carries the whole back book) |
| `servicing.csv` | month-end loan tape: EMI due, amount paid, outstanding principal, days past due |

Risk and finance want GNPA %, SMA buckets, roll rates and collection efficiency they can trust. The extracts are
not clean. They contain duplicate rows, blank keys, out-of-range values, bad dates, rows for loans that don't exist,
a file delivered twice, and a month where the source team added a column and reordered the file without notice.

The pipeline has to load all of it, catch every problem, never lose a row silently, and give the same answer
however many times it is run.

## Quick start

```bash
python -m venv .venv
.venv\Scripts\activate            # macOS/Linux: source .venv/bin/activate
pip install -r requirements.txt

python run.py generate            # 12 months of source extracts (Apr 2025 - Mar 2026) in data/landing/
python run.py run                 # load every month that has new files
python run.py status              # run log, DQ issues, quarantine, portfolio summary
pytest -q                         # 8 end-to-end tests
python scripts/make_visuals.py    # redraw docs/*.png
```

Other commands: `python run.py run --period 2026-03` reloads one month, and `python run.py full-refresh` rebuilds
Silver and Gold from Bronze.

A full 12-month load (about 87,000 raw rows) takes around 7 seconds on a laptop.

## How it works

### Bronze: raw, complete, loaded once
- Every file is read with all columns as text, so nothing is lost to a bad cast. Each row is stamped with
  `_file_id`, `_row_num` and `_period` for lineage.
- A **file manifest** stores each file's SHA-256. A file whose content has already been loaded is skipped,
  whatever its name, so a re-sent file can't double the numbers.
- **Header contract check:** columns are matched by name, not position. An extra column is a WARN and is ignored.
  A missing column is a FAIL.

### Silver: typed, validated, deduplicated
- `TRY_CAST` for every typed column. Each row gets the **first rule it breaks** as its reject reason
  (see [sql/silver](sql/silver)).
- Rejected rows go to `silver.quarantine` with the reason and the original record as JSON.
  **Reconciliation:** bronze rows = silver rows + quarantined rows, checked every period.
- Duplicates are resolved deterministically (latest `updated_at` wins for borrowers, first row for loans and the tape).
- Referential checks: a loan needs a known borrower, and a tape row needs a known loan.
- **Latest delivery wins:** if a corrected file arrives for a month, Silver reads only the newest file.

### Gold: star schema for reporting
| Table | Notes |
|---|---|
| `dim_borrower` | **SCD Type 2** on city, state, employment, income and credit score (row hash), with `valid_from`, exclusive `valid_to` and `is_current` |
| `dim_loan` | sanction terms, product group (secured / unsecured) |
| `dim_period` | month grain with **Indian financial year** (FY2025-26, Q1 = Apr–Jun) |
| `fact_loan_monthly` | one row per loan per month-end. The borrower join is **point-in-time**: the version valid on the last day of the month |
| `v_portfolio_summary`, `v_portfolio_monthly`, `v_roll_rate` | GNPA, SMA counts, collection efficiency and bucket-to-bucket roll rates |

Asset classes follow the RBI norms: Standard, SMA-0 (1–30 DPD), SMA-1 (31–60), SMA-2 (61–90),
NPA (over 90 days past due).

Example of SCD2 history in `dim_borrower` (a borrower whose credit score was refreshed twice):

| borrower_id | credit_score | valid_from | valid_to | is_current |
|---|---|---|---|---|
| B000044 | 824 | 2022-09-28 | 2025-05-22 | false |
| B000044 | 778 | 2025-05-22 | 2025-12-08 | false |
| B000044 | 819 | 2025-12-08 | 9999-12-31 | true |

### Orchestration: atomic, gated, logged
- Each month runs in **one transaction**: Bronze, Silver, Gold and the DQ checks. If any check fails, the
  whole month rolls back, including the Bronze rows and the manifest entry, and later months are not loaded.
  Fix the file, rerun, and it picks up where it stopped.
- **Idempotent:** a second `run` loads nothing. Reloading the latest month gives identical Gold.
- **Ordering guard:** reloading a month older than the last one loaded is refused, because it would corrupt
  SCD2 history. `full-refresh` replays every month from Bronze in order instead.
- Every run is written to `meta.pipeline_runs`, and every check result to `meta.dq_results`.

### Data-quality gate

| Layer | Check | Fails the run when |
|---|---|---|
| Bronze | `schema_drift` | an expected column is missing (an extra column only warns) |
| Bronze | `duplicate_file` | never: the duplicate is skipped and logged as WARN |
| Silver | `reconciliation` | bronze ≠ silver + quarantine |
| Silver | `quarantine_rate` | more than 20% of a file is rejected (over 2% warns) |
| Silver | `freshness` | no loan tape for the month |
| Silver | `volume_change` | never: warns when the tape moves more than 25% month on month |
| Gold | `fact_unique_grain` | a loan appears twice in a month |
| Gold | `fact_orphan_keys` | a fact row has no loan or borrower key |
| Gold | `fact_reconciliation`, `fact_amount_reconciliation` | row count or total outstanding differs between Silver and Gold |
| Gold | `scd2_single_current`, `scd2_no_overlap` | a borrower has zero or two current versions, or overlapping date ranges |
| Gold | `dim_loan_unique` | a loan_id appears twice in `dim_loan` |

## What the run catches

On the default 12-month dataset:

- **87,469** raw rows in, **1,248** quarantined with a reason, **69,698** fact rows, **1,555** SCD2 history rows.
- **181** DQ checks on the final run of each month: **0 failures**, 3 warnings (the re-sent file, the schema change,
  and one month where 2% of new loans were rejected).
- The largest quarantine bucket is `unknown_loan`. When a loan record is rejected (for example, an 85.5% interest
  rate), its tape rows have no valid parent every month after that. The pipeline holds them instead of loading
  facts with missing keys, which is the cue to get the loan master fixed at source.
- Portfolio view: GNPA fell from 2.0% to 1.5% over the year as the book grew from ₹1,492 Cr to ₹2,542 Cr.
  Unsecured personal loans run at 3.5–6.1%, secured at 1.4–2.0%. 69% of SMA-2 loans rolled into NPA in March 2026.

## Tests and CI

`tests/test_pipeline.py` generates a small 8-month dataset and checks that:

1. every month loads, and no row is lost between layers;
2. the re-sent file, the schema drift, duplicates, orphans and negative values are all caught;
3. a rerun changes nothing, and a forced reload of the latest month gives identical Gold;
4. reloading an old month is refused;
5. a full refresh from Bronze rebuilds exactly the same Gold tables;
6. SCD2 has history, and every fact row joins to the borrower version valid at month end;
7. a corrupted month fails the quality gate, rolls back completely (no Bronze, Silver, Gold or manifest rows)
   and loads cleanly once the file is fixed.

GitHub Actions ([.github/workflows/ci.yml](.github/workflows/ci.yml)) runs the tests, then a full 12-month
load, a second idempotent run and a full refresh on every push.

## Project layout

```
run.py                      CLI: generate | run | full-refresh | status
pipeline/
  generate.py               seeded source-system simulator (amortisation, delinquency, CDC, dirty data)
  bronze.py                 landing -> bronze: manifest, checksums, header contract
  dq.py                     data-quality checks and thresholds
  runner.py                 per-period transaction, quality gate, run log, full refresh
  db.py                     DuckDB connection and SQL file runner
sql/
  00_meta_bronze.sql        control tables and raw tables
  01_silver_gold.sql        silver, quarantine, star schema, dim_period
  02_views.sql              portfolio and roll-rate marts, DQ view
  silver/*.sql              bronze -> silver per entity
  gold/*.sql                SCD2 dimension, loan dimension, monthly fact
tests/                      end-to-end pytest suite
scripts/make_visuals.py     README images
```

## Mapping to a cloud stack

The design carries over directly to Azure. DuckDB and local files just make it free to run and quick to review.

| Here | Azure equivalent |
|---|---|
| `data/landing/YYYY-MM/` | ADLS Gen2 landing container, partitioned by period |
| `run.py` / `runner.py` | Azure Data Factory pipeline with a ForEach over periods, or a Databricks Workflow |
| `bronze/silver/gold` schemas in DuckDB | Delta tables in a Databricks or Fabric lakehouse (medallion) |
| SQL files | Spark SQL / T-SQL notebooks; the SCD2 step becomes a Delta `MERGE` |
| `meta.file_manifest`, `meta.pipeline_runs` | control tables for metadata-driven ingestion |
| one transaction per period | write-audit-publish: load to staging, run DQ, then swap or commit |
| GitHub Actions | the same CI, plus deployment of ADF / Databricks assets |

## Limits

- The data is synthetic. It comes from a seeded simulator built on real lending mechanics (EMI amortisation, DPD
  ageing from the oldest unpaid instalment, RBI asset classes), not from any real lender.
- The pipeline is single-node and batch. Streaming and very large volumes would need Spark or a warehouse engine.
- A corrected file for an *older* month needs a full refresh. That is deliberate, so that SCD2 history stays correct.
