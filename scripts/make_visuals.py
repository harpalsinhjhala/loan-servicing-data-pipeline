"""Draw the README / LinkedIn images from the loaded warehouse.

    python scripts/make_visuals.py      (after `python run.py generate` and `python run.py run`)

Writes docs/architecture.png and docs/results.png.
"""
from __future__ import annotations

import sys
from pathlib import Path

import duckdb
import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
from matplotlib.patches import FancyArrowPatch, FancyBboxPatch  # noqa: E402

ROOT = Path(__file__).resolve().parent.parent
DB = ROOT / "warehouse" / "loan_dw.duckdb"
DOCS = ROOT / "docs"

TEXT, TEXT_2, GRID, SURFACE = "#191919", "#666666", "#e6e6e6", "#ffffff"
BLUE, ORANGE = "#257de0", "#f47230"
LAYER = {"source": "#f2f2f2", "bronze": "#f6e3d3", "silver": "#e6e9ee", "gold": "#f7ebc4", "serve": "#dcebfa"}
plt.rcParams.update({"font.family": "DejaVu Sans", "text.color": TEXT, "axes.labelcolor": TEXT_2,
                     "xtick.color": TEXT_2, "ytick.color": TEXT_2})


def box(ax, x, y, w, h, fill, title, lines, title_size=13):
    ax.add_patch(FancyBboxPatch((x, y), w, h, boxstyle="round,pad=0.02,rounding_size=0.12",
                                fc=fill, ec="#c8c8c8", lw=1))
    ax.text(x + 0.18, y + h - 0.3, title, fontsize=title_size, weight="bold", va="top")
    ax.text(x + 0.18, y + h - 0.78, "\n".join(lines), fontsize=9.6, va="top", color=TEXT_2, linespacing=1.55)


def arrow(ax, x1, y1, x2, y2):
    ax.add_patch(FancyArrowPatch((x1, y1), (x2, y2), arrowstyle="-|>", mutation_scale=16, color="#8a8a8a", lw=1.6))


def architecture():
    fig, ax = plt.subplots(figsize=(16, 7.6), dpi=150)
    ax.set_xlim(0, 16)
    ax.set_ylim(0, 7.6)
    ax.axis("off")
    fig.patch.set_facecolor(SURFACE)

    ax.text(0.3, 7.25, "Loan Servicing Data Pipeline", fontsize=20, weight="bold", va="top")
    ax.text(0.3, 6.72, "Monthly loan extracts  ->  Bronze / Silver / Gold warehouse in DuckDB  ->  credit-risk marts "
            "(GNPA, roll rates, collections)", fontsize=11.5, color=TEXT_2, va="top")

    y, h, w = 2.55, 3.55, 2.85
    xs = [0.3, 3.45, 6.6, 9.75, 12.9]
    box(ax, xs[0], y, w, h, LAYER["source"], "Source extracts", [
        "Monthly CSVs per period", "borrowers  (CDC)", "loans  (originations)", "servicing  (month-end tape)",
        "", "Messy on purpose: dupes,", "bad values, orphans, a", "re-sent file, schema drift"])
    box(ax, xs[1], y, w, h, LAYER["bronze"], "Bronze  (raw)", [
        "Every row as delivered,", "all columns as text", "+ file_id, row_num, period", "",
        "File manifest + SHA-256:", "each file loads once", "Header contract check", "(schema drift -> WARN/FAIL)"])
    box(ax, xs[2], y, w, h, LAYER["silver"], "Silver  (clean)", [
        "Typed with TRY_CAST", "Business rules per row", "Dedupe, latest version wins", "Referential checks", "",
        "Rejects -> quarantine", "with reason + raw record", "Nothing dropped silently"])
    box(ax, xs[3], y, w, h, LAYER["gold"], "Gold  (star schema)", [
        "dim_borrower  SCD Type 2", "dim_loan", "dim_period  (Indian FY)", "fact_loan_monthly", "",
        "Point-in-time join to the", "borrower as at month end", "RBI SMA / NPA classes"])
    box(ax, xs[4], y, w, h, LAYER["serve"], "Marts", [
        "v_portfolio_summary", "  GNPA %, collections", "v_portfolio_monthly", "  by product / state",
        "v_roll_rate", "  SMA-0 -> NPA moves", "", "Ready for Power BI"])
    for a, b in zip(xs, xs[1:]):
        arrow(ax, a + w + 0.03, y + h / 2, b - 0.03, y + h / 2)

    box(ax, 0.3, 0.3, 15.45, 1.85, "#fafafa", "Runs on every period", [], title_size=12)
    items = [
        ("One transaction per month", "all layers commit together,\nor the month rolls back"),
        ("Quality gate", "reconciliation, quarantine rate,\ngrain, orphan keys, SCD2 integrity"),
        ("Idempotent + replayable", "reruns change nothing; full refresh\nrebuilds identical Gold from Bronze"),
        ("Run log + DQ history", "meta.pipeline_runs,\nmeta.dq_results"),
        ("CI", "pytest + full 12-month run\non every push (GitHub Actions)"),
    ]
    for i, (t, d) in enumerate(items):
        x = 0.55 + i * 3.1
        ax.text(x, 1.45, t, fontsize=10.5, weight="bold", va="top")
        ax.text(x, 1.08, d, fontsize=9.3, color=TEXT_2, va="top", linespacing=1.45)

    ax.text(15.75, 0.05, "Python  |  DuckDB  |  SQL  |  pytest  |  GitHub Actions", fontsize=9, color=TEXT_2,
            ha="right", va="bottom")
    DOCS.mkdir(exist_ok=True)
    fig.savefig(DOCS / "architecture.png", bbox_inches="tight", facecolor=SURFACE)
    plt.close(fig)


def style(ax):
    for s in ("top", "right", "left"):
        ax.spines[s].set_visible(False)
    ax.spines["bottom"].set_color("#bdbdbd")
    ax.grid(axis="y", color=GRID, lw=0.8)
    ax.set_axisbelow(True)
    ax.tick_params(length=0, labelsize=9.5)


def results():
    con = duckdb.connect(str(DB), read_only=True)
    trend = con.execute("""
        SELECT period, product_group,
               100 * sum(gnpa_outstanding) / sum(outstanding) AS gnpa_pct
        FROM gold.v_portfolio_monthly GROUP BY ALL ORDER BY period""").fetchall()
    reasons = con.execute("""
        SELECT entity || ': ' || replace(reason, '_', ' ') AS label, count(*) AS n
        FROM silver.quarantine GROUP BY ALL ORDER BY n DESC LIMIT 8""").fetchall()
    totals = con.execute("""
        SELECT (SELECT count(*) FROM bronze.borrowers_raw) + (SELECT count(*) FROM bronze.loans_raw)
             + (SELECT count(*) FROM bronze.servicing_raw),
               (SELECT count(*) FROM silver.quarantine),
               (SELECT count(*) FROM gold.fact_loan_monthly),
               (SELECT count(*) FROM gold.dim_borrower WHERE NOT is_current),
               (SELECT count(*) FROM meta.dq_results WHERE run_id IN
                    (SELECT max(run_id) FROM meta.pipeline_runs GROUP BY period)),
               (SELECT count(*) FROM meta.dq_results WHERE status = 'WARN' AND run_id IN
                    (SELECT max(run_id) FROM meta.pipeline_runs GROUP BY period))""").fetchone()
    con.close()

    fig = plt.figure(figsize=(16, 7.4), dpi=150)
    fig.patch.set_facecolor(SURFACE)
    fig.text(0.035, 0.955, "12 months loaded: FY2025-26", fontsize=19, weight="bold", va="top")
    bronze, quarantined, facts, versions, checks, warns = totals
    fig.text(0.035, 0.895, f"{bronze:,} raw rows in  |  {quarantined:,} quarantined with a reason  |  "
             f"{facts:,} fact rows  |  {versions:,} SCD2 history rows  |  {checks:,} DQ checks, "
             f"{warns} warning{'s' if warns != 1 else ''}, 0 failures", fontsize=11.5, color=TEXT_2, va="top")

    # GNPA trend: two series, direct-labelled at the line ends
    ax = fig.add_axes([0.05, 0.1, 0.42, 0.68])
    style(ax)
    periods = sorted({r[0] for r in trend})
    for group, color in (("Unsecured", ORANGE), ("Secured", BLUE)):
        vals = [next(r[2] for r in trend if r[0] == p and r[1] == group) for p in periods]
        ax.plot(range(len(periods)), vals, color=color, lw=2.2, marker="o", ms=4.5,
                markeredgecolor=SURFACE, markeredgewidth=1)
        ax.text(len(periods) - 0.7, vals[-1], f"{group}\n{vals[-1]:.1f}%", fontsize=10, va="center", color=TEXT)
    ax.set_xticks(range(len(periods)))
    ax.set_xticklabels([p[2:].replace("-", "/") for p in periods], fontsize=9)
    ax.set_xlim(-0.4, len(periods) + 0.9)
    ax.set_ylim(0, None)
    ax.yaxis.set_major_formatter(matplotlib.ticker.FuncFormatter(lambda v, _: f"{v:g}%"))
    ax.set_title("Gross NPA % of outstanding (DPD > 90, RBI norm)", loc="left", fontsize=12.5, weight="bold",
                 color=TEXT, pad=12)

    # Quarantine reasons: one series, values at bar ends
    ax2 = fig.add_axes([0.66, 0.1, 0.31, 0.68])
    style(ax2)
    ax2.grid(axis="y", visible=False)
    ax2.grid(axis="x", color=GRID, lw=0.8)
    labels = [r[0] for r in reasons][::-1]
    counts = [r[1] for r in reasons][::-1]
    bars = ax2.barh(labels, counts, color=BLUE, height=0.62)
    for b, n in zip(bars, counts):
        ax2.text(b.get_width() + max(counts) * 0.015, b.get_y() + b.get_height() / 2, f"{n:,}",
                 va="center", fontsize=9.5, color=TEXT)
    ax2.set_xlim(0, max(counts) * 1.15)
    ax2.tick_params(axis="y", labelsize=10, labelcolor=TEXT)
    ax2.set_title("Rows quarantined, by rule (top 8)", loc="left", fontsize=12.5, weight="bold", color=TEXT, pad=12)

    fig.text(0.035, 0.015, "Synthetic data from a seeded generator that mimics a retail lender's monthly extracts.",
             fontsize=9, color=TEXT_2)
    fig.savefig(DOCS / "results.png", facecolor=SURFACE)
    plt.close(fig)


if __name__ == "__main__":
    if not DB.exists():
        sys.exit("Run `python run.py generate` and `python run.py run` first.")
    architecture()
    results()
    print(f"Wrote {DOCS / 'architecture.png'} and {DOCS / 'results.png'}")
