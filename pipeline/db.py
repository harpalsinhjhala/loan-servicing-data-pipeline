"""DuckDB connection and a small runner for the .sql files in /sql."""
from __future__ import annotations

import re
from pathlib import Path

import duckdb

SQL_DIR = Path(__file__).resolve().parent.parent / "sql"
_PARAM = re.compile(r"\$([a-z_]+)")


def connect(db_path: Path) -> duckdb.DuckDBPyConnection:
    db_path = Path(db_path)
    db_path.parent.mkdir(parents=True, exist_ok=True)
    return duckdb.connect(str(db_path))


def split_statements(text: str) -> list[str]:
    """Drop -- comments, then split on semicolons (the SQL files keep them out of strings)."""
    no_comments = "\n".join(line.split("--", 1)[0] for line in text.splitlines())
    return [s.strip() for s in no_comments.split(";") if s.strip()]


def run_sql_file(con: duckdb.DuckDBPyConnection, rel_path: str, **params) -> None:
    for stmt in split_statements((SQL_DIR / rel_path).read_text(encoding="utf-8")):
        used = {name: params[name] for name in set(_PARAM.findall(stmt))}
        con.execute(stmt, used) if used else con.execute(stmt)


def init_schema(con: duckdb.DuckDBPyConnection) -> None:
    run_sql_file(con, "00_meta_bronze.sql")
    run_sql_file(con, "01_silver_gold.sql")
    run_sql_file(con, "02_views.sql")


def drop_silver_gold(con: duckdb.DuckDBPyConnection) -> None:
    con.execute("DROP SCHEMA IF EXISTS gold CASCADE")
    con.execute("DROP SCHEMA IF EXISTS silver CASCADE")
    run_sql_file(con, "01_silver_gold.sql")
    run_sql_file(con, "02_views.sql")


def scalar(con: duckdb.DuckDBPyConnection, sql: str, params: list | dict | None = None):
    row = con.execute(sql, params or []).fetchone()
    return row[0] if row else None
