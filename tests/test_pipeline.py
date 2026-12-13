"""End-to-end tests on a small generated dataset (8 months, ~600 loans)."""
from __future__ import annotations

import csv
import shutil
from pathlib import Path

import duckdb
import pytest

from pipeline import runner
from pipeline.generate import generate

PERIODS = 8


def small_landing(path: Path) -> Path:
    generate(path, periods=PERIODS, back_book=400, new_per_month=(25, 35), seed=7)
    return path


def gold_snapshot(db: Path) -> dict[str, list[tuple]]:
    with duckdb.connect(str(db), read_only=True) as con:
        return {
            "fact": con.execute("""SELECT period_key, loan_sk, borrower_sk, emi_due, amount_paid,
                                          outstanding_principal, days_past_due, asset_class
                                   FROM gold.fact_loan_monthly ORDER BY period_key, loan_sk""").fetchall(),
            "dim_borrower": con.execute("SELECT * FROM gold.dim_borrower ORDER BY borrower_sk").fetchall(),
            "dim_loan": con.execute("SELECT * FROM gold.dim_loan ORDER BY loan_sk").fetchall(),
        }


@pytest.fixture(scope="module")
def loaded(tmp_path_factory):
    root = tmp_path_factory.mktemp("e2e")
    landing = small_landing(root / "landing")
    db = root / "dw.duckdb"
    results = runner.run_incremental(db, landing)
    return db, landing, results


def test_every_period_loads(loaded):
    _, _, results = loaded
    assert [r.status for r in results] == ["SUCCESS"] * PERIODS
    assert all(r.rows_fact > 0 for r in results)


def test_no_row_is_lost(loaded):
    db, _, _ = loaded
    with duckdb.connect(str(db), read_only=True) as con:
        bad = con.execute("""SELECT count(*) FROM meta.dq_results
                             WHERE check_name IN ('reconciliation', 'fact_reconciliation') AND status <> 'PASS'""").fetchone()[0]
    assert bad == 0


def test_messy_source_is_caught(loaded):
    db, _, results = loaded
    found = {(c.check_name, c.entity) for r in results for c in r.checks if c.status == "WARN"}
    assert ("duplicate_file", "servicing") in found      # servicing_resend.csv
    assert ("schema_drift", "servicing") in found        # extra collection_agent column
    with duckdb.connect(str(db), read_only=True) as con:
        reasons = {r[0] for r in con.execute("SELECT DISTINCT reason FROM silver.quarantine").fetchall()}
    assert {"duplicate_key", "unknown_loan", "negative_value"} <= reasons


def test_rerun_is_idempotent(loaded):
    db, landing, _ = loaded
    before = gold_snapshot(db)
    assert runner.run_incremental(db, landing) == []  # nothing new to load
    last = sorted(p.name for p in landing.iterdir())[-1]
    again = runner.run_incremental(db, landing, only=last)  # force a reload of the latest month
    assert again[0].status == "SUCCESS" and again[0].files_loaded == 0
    assert gold_snapshot(db) == before


def test_old_period_reload_is_refused(loaded):
    db, landing, _ = loaded
    first = sorted(p.name for p in landing.iterdir())[0]
    with pytest.raises(RuntimeError, match="full-refresh"):
        runner.run_incremental(db, landing, only=first)


def test_full_refresh_rebuilds_identical_gold(loaded, tmp_path):
    db, _, _ = loaded
    copy = tmp_path / "copy.duckdb"
    shutil.copyfile(db, copy)
    before = gold_snapshot(copy)
    results = runner.full_refresh(copy)
    assert [r.status for r in results] == ["SUCCESS"] * PERIODS
    assert gold_snapshot(copy) == before


def test_scd2_history(loaded):
    db, _, _ = loaded
    with duckdb.connect(str(db), read_only=True) as con:
        versions = con.execute("SELECT count(*) FROM gold.dim_borrower WHERE NOT is_current").fetchone()[0]
        # facts join the borrower version that was valid at month end
        wrong = con.execute("""
            SELECT count(*) FROM gold.fact_loan_monthly f
            JOIN gold.dim_period p USING (period_key)
            JOIN gold.dim_borrower b USING (borrower_sk)
            WHERE NOT (p.period_end >= b.valid_from AND p.period_end < b.valid_to)""").fetchone()[0]
    assert versions > 0
    assert wrong == 0


def test_bad_file_rolls_back_the_whole_period(tmp_path):
    landing = small_landing(tmp_path / "landing")
    db = tmp_path / "dw.duckdb"
    periods = sorted(p.name for p in landing.iterdir())
    target = landing / periods[3] / "servicing.csv"
    good = target.read_text(encoding="utf-8")

    with target.open(encoding="utf-8") as f:  # break every amount in month 4
        rows = list(csv.DictReader(f))
    with target.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows({**r, "amount_paid": "-1"} for r in rows)

    results = runner.run_incremental(db, landing)
    assert [r.status for r in results] == ["SUCCESS"] * 3 + ["FAILED"]  # stops at the bad month
    with duckdb.connect(str(db), read_only=True) as con:
        key = int(periods[3].replace("-", ""))
        assert con.execute("SELECT count(*) FROM gold.fact_loan_monthly WHERE period_key = ?", [key]).fetchone()[0] == 0
        assert con.execute("SELECT count(*) FROM meta.file_manifest WHERE period = ?", [periods[3]]).fetchone()[0] == 0
        assert con.execute("SELECT count(*) FROM bronze.servicing_raw WHERE _period = ?", [periods[3]]).fetchone()[0] == 0

    target.write_text(good, encoding="utf-8")  # source team re-sends a fixed file
    results = runner.run_incremental(db, landing)
    assert [r.status for r in results] == ["SUCCESS"] * (PERIODS - 3)
