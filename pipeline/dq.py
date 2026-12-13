"""Data-quality checks. Any FAIL stops the run and rolls the whole period back."""
from __future__ import annotations

from dataclasses import dataclass

import duckdb

from .db import _PARAM

QUARANTINE_WARN = 0.02   # more than 2% of a file rejected: flag it
QUARANTINE_FAIL = 0.20   # more than 20% rejected: the file is broken, stop
VOLUME_WARN = 0.25       # loan tape grew or shrank more than 25% month on month


@dataclass
class Result:
    layer: str
    check_name: str
    entity: str
    status: str          # PASS / WARN / FAIL
    failed_rows: int
    rule: str
    details: str = ""


def _count(con: duckdb.DuckDBPyConnection, sql: str, params: dict) -> int:
    used = {name: params[name] for name in set(_PARAM.findall(sql))}
    return int(con.execute(sql, used).fetchone()[0] or 0)


def _hard(layer: str, name: str, entity: str, failed: int, rule: str, details: str = "") -> Result:
    return Result(layer, name, entity, "PASS" if failed == 0 else "FAIL", failed, rule, details)


def run_checks(con: duckdb.DuckDBPyConnection, period: str, period_key: int, results: list[Result]) -> None:
    p = {"period": period, "period_key": period_key}

    # --- Silver: reconciliation and rejection rates ---------------------------------
    for entity, silver_table, silver_period_col in [("borrowers", "silver.borrowers", "_period"),
                                                     ("loans", "silver.loans", "_period"),
                                                     ("servicing", "silver.servicing", "period")]:
        bronze_rows = _count(con, f"""
            SELECT count(*) FROM bronze.{entity}_raw
            WHERE _file_id = (SELECT max(file_id) FROM meta.file_manifest WHERE period = $period AND entity = '{entity}')
        """, p)
        silver_rows = _count(con, f"SELECT count(*) FROM {silver_table} WHERE {silver_period_col} = $period", p)
        quarantined = _count(con, f"SELECT count(*) FROM silver.quarantine WHERE period = $period AND entity = '{entity}'", p)
        gap = bronze_rows - silver_rows - quarantined
        results.append(_hard("silver", "reconciliation", entity, abs(gap), "bronze = silver + quarantine",
                             f"bronze {bronze_rows:,} = silver {silver_rows:,} + quarantine {quarantined:,}"))
        rate = quarantined / bronze_rows if bronze_rows else 0.0
        status = "FAIL" if rate > QUARANTINE_FAIL else "WARN" if rate > QUARANTINE_WARN else "PASS"
        reasons = con.execute("""
            SELECT string_agg(reason || '=' || n, ', ' ORDER BY n DESC) FROM (
                SELECT reason, count(*) AS n FROM silver.quarantine
                WHERE period = $period AND entity = $entity GROUP BY reason)
        """, {"period": period, "entity": entity}).fetchone()[0]
        results.append(Result("silver", "quarantine_rate", entity, status, quarantined,
                               f"warn > {QUARANTINE_WARN:.0%}, fail > {QUARANTINE_FAIL:.0%}",
                               f"{rate:.2%} rejected" + (f" ({reasons})" if reasons else "")))

    # --- Freshness and volume ---------------------------------------------------------
    tape_rows = _count(con, "SELECT count(*) FROM silver.servicing WHERE period = $period", p)
    results.append(_hard("silver", "freshness", "servicing", 0 if tape_rows else 1, "loan tape present for period",
                         f"{tape_rows:,} rows"))
    prev_rows = _count(con, """
        SELECT count(*) FROM gold.fact_loan_monthly
        WHERE period_key = (SELECT prev_period_key FROM gold.dim_period WHERE period_key = $period_key)
    """, p)
    if prev_rows:
        change = tape_rows / prev_rows - 1
        results.append(Result("silver", "volume_change", "servicing", "WARN" if abs(change) > VOLUME_WARN else "PASS",
                              0, f"|month-on-month change| <= {VOLUME_WARN:.0%}", f"{change:+.1%} vs previous month"))

    # --- Gold: model integrity --------------------------------------------------------
    gold_checks = [
        ("fact_unique_grain", "fact_loan_monthly", "one row per loan per month", """
            SELECT count(*) FROM (SELECT loan_sk FROM gold.fact_loan_monthly WHERE period_key = $period_key
                                  GROUP BY loan_sk HAVING count(*) > 1)"""),
        ("fact_orphan_keys", "fact_loan_monthly", "every fact row has a loan and borrower key", """
            SELECT count(*) FROM gold.fact_loan_monthly
            WHERE period_key = $period_key AND (loan_sk IS NULL OR borrower_sk IS NULL)"""),
        ("fact_reconciliation", "fact_loan_monthly", "silver tape rows = fact rows", """
            SELECT abs((SELECT count(*) FROM silver.servicing WHERE period = $period)
                     - (SELECT count(*) FROM gold.fact_loan_monthly WHERE period_key = $period_key))"""),
        ("fact_amount_reconciliation", "fact_loan_monthly", "silver outstanding = fact outstanding", """
            SELECT CASE WHEN (SELECT coalesce(sum(outstanding_principal), 0) FROM silver.servicing WHERE period = $period)
                           = (SELECT coalesce(sum(outstanding_principal), 0) FROM gold.fact_loan_monthly WHERE period_key = $period_key)
                        THEN 0 ELSE 1 END"""),
        ("scd2_single_current", "dim_borrower", "exactly one current version per borrower", """
            SELECT count(*) FROM (SELECT borrower_id FROM gold.dim_borrower GROUP BY borrower_id
                                  HAVING count(*) FILTER (WHERE is_current) <> 1)"""),
        ("scd2_no_overlap", "dim_borrower", "versions of a borrower never overlap", """
            SELECT count(*) FROM (
                SELECT valid_from, lag(valid_to) OVER (PARTITION BY borrower_id ORDER BY valid_from) AS prev_to
                FROM gold.dim_borrower) WHERE valid_from < prev_to"""),
        ("dim_loan_unique", "dim_loan", "loan_id unique in dim_loan", """
            SELECT count(*) - count(DISTINCT loan_id) FROM gold.dim_loan"""),
    ]
    for name, entity, rule, sql in gold_checks:
        results.append(_hard("gold", name, entity, _count(con, sql, p), rule))
