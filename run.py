"""Command line for the loan servicing pipeline.

    python run.py generate                 # write 12 months of synthetic source extracts
    python run.py run                      # load every period that has new files
    python run.py run --period 2025-06     # (re)load one period
    python run.py full-refresh             # rebuild Silver and Gold from Bronze
    python run.py status                   # run log, latest DQ results, portfolio summary
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

from pipeline import runner
from pipeline.db import connect, init_schema
from pipeline.generate import generate

ROOT = Path(__file__).resolve().parent
DEFAULT_DB = ROOT / "warehouse" / "loan_dw.duckdb"
DEFAULT_LANDING = ROOT / "data" / "landing"


def print_results(results: list[runner.RunResult]) -> None:
    if not results:
        print("Nothing to do: every landing period is already loaded.")
        return
    print(f"{'run':>4}  {'period':<8} {'status':<8} {'files':>5} {'bronze':>8} {'silver':>8} {'quarant.':>8} "
          f"{'fact':>7}  dq warn/fail")
    for r in results:
        warn = sum(c.status == "WARN" for c in r.checks)
        fail = sum(c.status == "FAIL" for c in r.checks)
        print(f"{r.run_id:>4}  {r.period:<8} {r.status:<8} {r.files_loaded:>5} {r.rows_bronze:>8,} "
              f"{r.rows_silver:>8,} {r.rows_quarantined:>8,} {r.rows_fact:>7,}  {warn}/{fail}")
        for c in r.checks:
            if c.status != "PASS":
                print(f"        {c.status:<4} {c.layer}.{c.check_name} [{c.entity}] {c.details}")
        if r.message:
            print(f"        {r.message}")


def print_table(con, sql: str) -> None:
    cur = con.execute(sql)
    cols = [d[0] for d in cur.description]
    rows = [["" if v is None else f"{v:,}" if isinstance(v, int) else str(v) for v in row] for row in cur.fetchall()]
    widths = [max(len(c), *(len(r[i]) for r in rows)) if rows else len(c) for i, c in enumerate(cols)]
    print("  ".join(c.ljust(w) for c, w in zip(cols, widths)))
    for r in rows:
        print("  ".join(v.ljust(w) for v, w in zip(r, widths)))


def status(db_path: Path) -> None:
    con = connect(db_path)
    init_schema(con)
    print("\nRun log (last 15)")
    print_table(con, """SELECT run_id, period, mode, status, files_loaded AS files, rows_bronze AS bronze,
                               rows_silver AS silver, rows_quarantined AS quarantined, rows_fact AS fact
                        FROM meta.pipeline_runs ORDER BY run_id DESC LIMIT 15""")
    print("\nData-quality issues (latest result per check, WARN/FAIL only)")
    print_table(con, """SELECT period, layer, check_name, entity, status, details FROM meta.v_dq_latest
                        WHERE status <> 'PASS' ORDER BY period, layer, check_name""")
    print("\nQuarantine by reason")
    print_table(con, "SELECT entity, reason, count(*) AS rows FROM silver.quarantine GROUP BY ALL ORDER BY 1, 3 DESC")
    print("\nPortfolio summary (gold.v_portfolio_summary)")
    print_table(con, """SELECT period, fiscal_year, active_loans, outstanding_cr, gnpa_cr, gnpa_pct, sma_loans,
                               collection_efficiency_pct AS coll_eff_pct
                        FROM gold.v_portfolio_summary ORDER BY period""")
    con.close()


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--db", type=Path, default=DEFAULT_DB)
    ap.add_argument("--landing", type=Path, default=DEFAULT_LANDING)
    sub = ap.add_subparsers(dest="cmd", required=True)
    g = sub.add_parser("generate", help="write synthetic monthly source extracts")
    g.add_argument("--periods", type=int, default=12)
    g.add_argument("--back-book", type=int, default=4000)
    g.add_argument("--seed", type=int, default=42)
    r = sub.add_parser("run", help="load new landing files (all periods, or one)")
    r.add_argument("--period")
    sub.add_parser("full-refresh", help="rebuild Silver and Gold from Bronze")
    sub.add_parser("status", help="run log, DQ results and portfolio summary")
    args = ap.parse_args(argv)

    if args.cmd == "generate":
        periods = generate(args.landing, periods=args.periods, back_book=args.back_book, seed=args.seed)
        print(f"Wrote {len(periods)} monthly extracts to {args.landing} ({periods[0]} to {periods[-1]})")
        return 0
    if args.cmd == "run":
        results = runner.run_incremental(args.db, args.landing, only=args.period)
    elif args.cmd == "full-refresh":
        results = runner.full_refresh(args.db)
    else:
        status(args.db)
        return 0
    print_results(results)
    return 0 if all(r.status == "SUCCESS" for r in results) else 1


if __name__ == "__main__":
    sys.exit(main())
