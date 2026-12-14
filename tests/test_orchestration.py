"""Unit tests for Dagster definitions and ops.pipeline_runs logging."""
from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path

import duckdb

from orchestration.pipeline_schedule import (
    defs,
    logpulse_1m_schedule,
    logpulse_pipeline_job,
    record_pipeline_run,
)


def test_dagster_definitions_load_cleanly():
    resolved = defs.resolve_all_job_defs()
    assert any(j.name == "logpulse_pipeline_job" for j in resolved)
    assert logpulse_pipeline_job.name == "logpulse_pipeline_job"
    assert logpulse_1m_schedule.cron_schedule == "* * * * *"


def test_record_pipeline_run_writes_ops_table(tmp_path: Path):
    db_path = tmp_path / "ops_test.duckdb"
    t0 = datetime(2026, 12, 8, 10, 0, 0, tzinfo=timezone.utc)
    t1 = datetime(2026, 12, 8, 10, 0, 4, tzinfo=timezone.utc)

    record_pipeline_run(
        duckdb_path=db_path,
        run_id="run-001",
        started_at=t0,
        finished_at=t1,
        duration_sec=4.0,
        rows_processed=995,
        rows_rejected=5,
        dbt_tests_passed=True,
        status="SUCCESS",
        dbt_tests_passed_count=34,
        dbt_tests_total_count=34,
    )

    con = duckdb.connect(str(db_path), read_only=True)
    row = con.execute(
        "SELECT run_id, rows_processed, rows_rejected, rejected_pct, dbt_tests_passed, "
        "dbt_tests_passed_count, dbt_tests_total_count, status FROM ops.pipeline_runs"
    ).fetchone()
    con.close()

    assert row == ("run-001", 995, 5, 0.5, True, 34, 34, "SUCCESS")
