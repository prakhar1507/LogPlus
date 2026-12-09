"""Ops table writer for LogPulse pipeline runs in DuckDB.

Records each orchestrated run's timing, volume, rejection rate, and dbt test
status into ops.pipeline_runs so the dashboard can monitor pipeline health.
"""
from __future__ import annotations

from datetime import datetime
from pathlib import Path

import duckdb


def record_pipeline_run(
    duckdb_path: Path,
    run_id: str,
    started_at: datetime,
    finished_at: datetime,
    duration_sec: float,
    rows_processed: int,
    rows_rejected: int,
    dbt_tests_passed: bool,
    status: str,
) -> None:
    """Create ops.pipeline_runs if needed and insert one run summary row."""
    duckdb_path.parent.mkdir(parents=True, exist_ok=True)
    total = rows_processed + rows_rejected
    rejected_pct = round((rows_rejected / total * 100.0), 4) if total > 0 else 0.0

    con = duckdb.connect(str(duckdb_path))
    try:
        con.execute("CREATE SCHEMA IF NOT EXISTS ops")
        con.execute(
            """
            CREATE TABLE IF NOT EXISTS ops.pipeline_runs (
                run_id VARCHAR PRIMARY KEY,
                started_at TIMESTAMPTZ,
                finished_at TIMESTAMPTZ,
                duration_sec DOUBLE,
                rows_processed BIGINT,
                rows_rejected BIGINT,
                rejected_pct DOUBLE,
                dbt_tests_passed BOOLEAN,
                status VARCHAR
            )
            """
        )
        con.execute(
            """
            INSERT OR REPLACE INTO ops.pipeline_runs (
                run_id, started_at, finished_at, duration_sec,
                rows_processed, rows_rejected, rejected_pct,
                dbt_tests_passed, status
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            [
                run_id,
                started_at,
                finished_at,
                round(duration_sec, 3),
                rows_processed,
                rows_rejected,
                rejected_pct,
                dbt_tests_passed,
                status,
            ],
        )
    finally:
        con.close()
