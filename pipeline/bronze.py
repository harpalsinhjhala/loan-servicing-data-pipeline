"""Landing -> Bronze: load each delivered CSV as-is, with lineage, exactly once."""
from __future__ import annotations

import hashlib
from pathlib import Path

import duckdb

from .db import scalar
from .dq import Result

# Load order matters: loans are checked against borrowers, the tape against loans.
ENTITIES = {
    "borrowers": ["borrower_id", "city", "state", "employment_type", "annual_income", "credit_score", "updated_at"],
    "loans": ["loan_id", "borrower_id", "product", "sanction_amount", "interest_rate", "tenure_months",
              "origination_date", "branch_state"],
    "servicing": ["as_of_month", "loan_id", "emi_due", "amount_paid", "outstanding_principal", "days_past_due"],
}


def sha256(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def new_files(con: duckdb.DuckDBPyConnection, folder: Path) -> list[Path]:
    """Files in a period folder whose content has never been loaded."""
    known = {r[0] for r in con.execute("SELECT checksum FROM meta.file_manifest").fetchall()}
    return [f for f in sorted(folder.glob("*.csv")) if sha256(f) not in known]


def ingest_period(con: duckdb.DuckDBPyConnection, period: str, folder: Path, run_id: int,
                  results: list[Result]) -> int:
    """Load every new file for the period into Bronze. Returns the number of files loaded."""
    loaded = 0
    for entity, expected in ENTITIES.items():
        for path in sorted(folder.glob(f"{entity}*.csv")):
            checksum = sha256(path)
            seen = con.execute("SELECT file_name, period FROM meta.file_manifest WHERE checksum = ?",
                               [checksum]).fetchone()
            if seen == (path.name, period):
                continue  # a rerun of this period: the file is already in Bronze
            if seen:
                results.append(Result("bronze", "duplicate_file", entity, "WARN", 1, "same checksum loaded once",
                                      f"{path.name} skipped: identical to {seen[1]}/{seen[0]}"))
                continue

            csv_sql = f"read_csv('{path.as_posix().replace(chr(39), chr(39) * 2)}', all_varchar = true, header = true)"
            header = {d[0].strip().lower(): d[0] for d in con.execute(f"SELECT * FROM {csv_sql} LIMIT 0").description}
            missing = [c for c in expected if c not in header]
            extra = [c for c in header if c not in expected]
            if missing or extra:
                results.append(Result("bronze", "schema_drift", entity, "FAIL" if missing else "WARN",
                                      len(missing) + len(extra), "header matches contract",
                                      f"{path.name}: missing={missing or '-'} extra={extra or '-'}"))

            select_cols = ", ".join(f'"{header[c]}" AS {c}' if c in header else f"NULL::VARCHAR AS {c}"
                                    for c in expected)
            file_id = scalar(con, "SELECT coalesce(max(file_id), 0) + 1 FROM meta.file_manifest")
            con.execute(f"""
                INSERT INTO bronze.{entity}_raw
                SELECT {select_cols}, {file_id}, row_number() OVER (), ?, now()
                FROM {csv_sql}
            """, [period])
            rows = scalar(con, f"SELECT count(*) FROM bronze.{entity}_raw WHERE _file_id = ?", [file_id])
            con.execute("INSERT INTO meta.file_manifest VALUES (?, ?, ?, ?, ?, ?, ?, now())",
                        [file_id, run_id, period, entity, path.name, checksum, rows])
            loaded += 1
    return loaded
