"""MySQL/MariaDB database schema, connections, and idempotent upsert helpers."""

from __future__ import annotations

from contextlib import contextmanager
from typing import Any, Iterator

import mysql.connector

from src.config import MYSQL_DATABASE, MYSQL_HOST, MYSQL_PASSWORD, MYSQL_PORT, MYSQL_USER

# Daftar putih nama tabel yang boleh diakses helper SQL untuk mencegah SQL injection
ALLOWED_TABLES = {"stg_dengue", "stg_weather", "fact_dengue_weather", "job_log"}

SCHEMA_STATEMENTS = [
    """
    CREATE TABLE IF NOT EXISTS stg_dengue (
        province_code VARCHAR(20) NOT NULL,
        province_name VARCHAR(100) NOT NULL,
        month CHAR(7) NOT NULL,
        dengue_cases INT NULL,
        source_name VARCHAR(100),
        case_definition_raw TEXT,
        case_definition_category VARCHAR(50),
        review_status VARCHAR(30),
        batch_id VARCHAR(100),
        updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
        PRIMARY KEY (province_code, month)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS stg_weather (
        province_code VARCHAR(20) NOT NULL,
        province_name VARCHAR(100) NOT NULL,
        month CHAR(7) NOT NULL,
        avg_temperature DOUBLE NULL,
        avg_humidity DOUBLE NULL,
        total_precipitation DOUBLE NULL,
        valid_hour_count INT NOT NULL,
        weather_quality_status VARCHAR(30),
        batch_id VARCHAR(100),
        updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
        PRIMARY KEY (province_code, month)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS fact_dengue_weather (
        province_code VARCHAR(20) NOT NULL,
        province_name VARCHAR(100) NOT NULL,
        month CHAR(7) NOT NULL,
        dengue_cases INT NULL,
        avg_temperature DOUBLE NULL,
        avg_humidity DOUBLE NULL,
        total_precipitation DOUBLE NULL,
        status VARCHAR(30) NOT NULL,
        updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
        PRIMARY KEY (province_code, month)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS job_log (
        job_id VARCHAR(120) PRIMARY KEY,
        batch_id VARCHAR(100) NOT NULL,
        task VARCHAR(40) NOT NULL,
        status VARCHAR(30) NOT NULL,
        error_message TEXT NULL,
        processed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
    )
    """,
]


def _validate_table(table_name: str) -> str:
    if table_name not in ALLOWED_TABLES:
        raise ValueError(f"Invalid table_name: {table_name}")
    return table_name


@contextmanager
def db_cursor(dictionary: bool = False) -> Iterator[Any]:
    """Yield a MySQL cursor and commit/rollback and close cleanly."""
    # autocommit=False memastikan seluruh query dalam blok `with` dijalankan dalam 1 transaksi
    conn = mysql.connector.connect(
        host=MYSQL_HOST, port=MYSQL_PORT, database=MYSQL_DATABASE,
        user=MYSQL_USER, password=MYSQL_PASSWORD, autocommit=False,
    )
    cur = conn.cursor(dictionary=dictionary)
    try:
        yield cur
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        cur.close()
        conn.close()


def init_schema() -> None:
    """Create staging, fact, and job_log tables if they do not exist."""
    with db_cursor() as cur:
        for stmt in SCHEMA_STATEMENTS:
            cur.execute(stmt)


def reset_tables() -> None:
    """Truncate all ETL tables (used before clean benchmark or demo runs)."""
    init_schema()
    with db_cursor() as cur:
        for table in ("fact_dengue_weather", "stg_dengue", "stg_weather", "job_log"):
            cur.execute(f"TRUNCATE TABLE {table}")


def upsert_rows(table_name: str, rows: list[dict[str, Any]], key_cols: tuple[str, ...]) -> int:
    """Idempotently insert or update rows in an allowed ETL table."""
    _validate_table(table_name)
    if not rows:
        return 0
    cols = list(rows[0].keys())
    col_sql = ", ".join(cols)
    val_sql = ", ".join(f"%({c})s" for c in cols)
    update_cols = [c for c in cols if c not in key_cols]
    upd_sql = ", ".join(f"{c} = VALUES({c})" for c in update_cols)
    # ON DUPLICATE KEY UPDATE membuat penulisan bersifat idempoten (aman jika job diulang tanpa duplikasi)
    sql = f"INSERT INTO {table_name} ({col_sql}) VALUES ({val_sql}) ON DUPLICATE KEY UPDATE {upd_sql}"
    with db_cursor() as cur:
        cur.executemany(sql, rows)
    return len(rows)


def log_job(job_id: str, batch_id: str, task: str, status: str, error_message: str | None = None) -> None:
    """Record or update job execution status in job_log."""
    upsert_rows(
        "job_log",
        [{"job_id": job_id, "batch_id": batch_id, "task": task, "status": status, "error_message": error_message}],
        key_cols=("job_id",),
    )


def fetch_table_rows(table_name: str, order_by: str = "") -> list[dict[str, Any]]:
    """Fetch all rows as dictionaries from an allowed ETL table."""
    clause = f" ORDER BY {order_by}" if order_by else ""
    with db_cursor(dictionary=True) as cur:
        cur.execute(f"SELECT * FROM {_validate_table(table_name)}{clause}")
        return list(cur.fetchall())


def count_rows(table_name: str) -> int:
    """Return exact row count of an allowed ETL table."""
    with db_cursor() as cur:
        cur.execute(f"SELECT COUNT(*) FROM {_validate_table(table_name)}")
        return int(cur.fetchone()[0])
