"""Orchestration: one atomic transaction per period, a quality gate, and a run log."""
from __future__ import annotations

import re
from dataclasses import dataclass, field
from datetime import date, datetime
from pathlib import Path

import duckdb

from . import bronze, dq
from .db import connect, drop_silver_gold, init_schema, run_sql_file, scalar

PERIOD_RE = re.compile(r"^\d{4}-\d{2}$")


class QualityGateError(Exception):
    pass


@dataclass
class RunResult:
    run_id: int
    period: str
    mode: str
    status: str = "RUNNING"
    files_loaded: int = 0
    rows_bronze: int = 0
    rows_silver: int = 0
    rows_quarantined: int = 0
    rows_fact: int = 0
    message: str = ""
    checks: list[dq.Result] = field(default_factory=list)


def period_bounds(period: str) -> tuple[int, date]:
    y, m = (int(x) for x in period.split("-"))
    nxt = date(y + (m == 12), m % 12 + 1, 1)
    return y * 100 + m, date.fromordinal(nxt.toordinal() - 1)


def landing_periods(landing_dir: Path) -> list[str]:
    return sorted(p.name for p in Path(landing_dir).iterdir() if p.is_dir() and PERIOD_RE.match(p.name))


def last_successful_period(con: duckdb.DuckDBPyConnection) -> str | None:
    return scalar(con, "SELECT max(period) FROM meta.pipeline_runs WHERE status = 'SUCCESS'")


def _counts(con: duckdb.DuckDBPyConnection, res: RunResult, period: str, period_key: int) -> None:
    res.rows_bronze = scalar(con, """
        SELECT (SELECT count(*) FROM bronze.borrowers_raw WHERE _period = $p)
             + (SELECT count(*) FROM bronze.loans_raw WHERE _period = $p)
             + (SELECT count(*) FROM bronze.servicing_raw WHERE _period = $p)""", {"p": period})
    res.rows_silver = scalar(con, """
        SELECT (SELECT count(*) FROM silver.borrowers WHERE _period = $p)
             + (SELECT count(*) FROM silver.loans WHERE _period = $p)
             + (SELECT count(*) FROM silver.servicing WHERE period = $p)""", {"p": period})
    res.rows_quarantined = scalar(con, "SELECT count(*) FROM silver.quarantine WHERE period = ?", [period])
    res.rows_fact = scalar(con, "SELECT count(*) FROM gold.fact_loan_monthly WHERE period_key = ?", [period_key])


def _log(con: duckdb.DuckDBPyConnection, res: RunResult, started: datetime) -> None:
    con.execute("INSERT INTO meta.pipeline_runs VALUES (?, ?, ?, ?, ?, now(), ?, ?, ?, ?, ?, ?)", [
        res.run_id, res.period, res.mode, res.status, started, res.files_loaded, res.rows_bronze,
        res.rows_silver, res.rows_quarantined, res.rows_fact, res.message])
    for c in res.checks:
        con.execute("INSERT INTO meta.dq_results VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, now())", [
            res.run_id, res.period, c.layer, c.check_name, c.entity, c.status, c.failed_rows, c.rule, c.details])


def run_period(con: duckdb.DuckDBPyConnection, period: str, landing_dir: Path | None, mode: str) -> RunResult:
    """Bronze -> Silver -> Gold -> DQ for one period, all or nothing.

    landing_dir=None replays the period from Bronze only (used by full refresh).
    """
    period_key, period_end = period_bounds(period)
    run_id = scalar(con, "SELECT coalesce(max(run_id), 0) + 1 FROM meta.pipeline_runs")
    res = RunResult(run_id, period, mode)
    started = datetime.now()
    params = {"period": period, "period_key": period_key, "period_end": period_end, "run_id": run_id}

    con.execute("BEGIN TRANSACTION")
    try:
        if landing_dir is not None:
            res.files_loaded = bronze.ingest_period(con, period, Path(landing_dir) / period, run_id, res.checks)
        for entity in bronze.ENTITIES:
            run_sql_file(con, f"silver/{entity}.sql", **params)
        run_sql_file(con, "gold/dim_borrower_scd2.sql", **params)
        run_sql_file(con, "gold/dim_loan.sql", **params)
        run_sql_file(con, "gold/fact_loan_monthly.sql", **params)
        dq.run_checks(con, period, period_key, res.checks)
        _counts(con, res, period, period_key)

        failed = [c for c in res.checks if c.status == "FAIL"]
        if failed:
            raise QualityGateError("; ".join(f"{c.layer}.{c.check_name}[{c.entity}]: {c.details or c.failed_rows}"
                                             for c in failed))
        con.execute("COMMIT")
        res.status = "SUCCESS"
    except QualityGateError as e:
        con.execute("ROLLBACK")
        res.status, res.message = "FAILED", f"quality gate: {e}"
    except Exception as e:  # noqa: BLE001 - anything else is logged as an error, then raised
        con.execute("ROLLBACK")
        res.status, res.message = "ERROR", f"{type(e).__name__}: {e}"
        _log(con, res, started)
        raise
    _log(con, res, started)
    return res


def run_incremental(db_path: Path, landing_dir: Path, only: str | None = None) -> list[RunResult]:
    """Process every landing period that has new files, in order. Stops at the first failure."""
    con = connect(db_path)
    try:
        init_schema(con)
        results = []
        for period in landing_periods(landing_dir):
            if only and period != only:
                continue
            last_ok = last_successful_period(con)
            pending = bronze.new_files(con, Path(landing_dir) / period)
            if last_ok and period < last_ok:
                if pending or only:
                    raise RuntimeError(f"{period} is older than the last loaded period {last_ok}. Reloading it "
                                       f"would break SCD2 history: run `full-refresh` to rebuild in order.")
                continue
            if last_ok and period == last_ok and not pending and not only:
                continue  # up to date
            res = run_period(con, period, landing_dir, "incremental")
            results.append(res)
            if res.status != "SUCCESS":
                break
        return results
    finally:
        con.close()


def full_refresh(db_path: Path) -> list[RunResult]:
    """Drop Silver and Gold and rebuild every period from Bronze, oldest first."""
    con = connect(db_path)
    try:
        init_schema(con)
        drop_silver_gold(con)
        periods = [r[0] for r in con.execute("SELECT DISTINCT period FROM meta.file_manifest ORDER BY 1").fetchall()]
        results = []
        for period in periods:
            res = run_period(con, period, None, "full_refresh")
            results.append(res)
            if res.status != "SUCCESS":
                break
        return results
    finally:
        con.close()
