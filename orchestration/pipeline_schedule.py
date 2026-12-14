"""Dagster definitions and ops.pipeline_runs logging for LogPulse.

Runs a single sequential asset job on a 1-minute schedule:
  1. bronze_logs      -> incremental byte-offset ingestion to Bronze Parquet
  2. dbt_analytics    -> dbt build (Silver + Gold models & all data-quality tests)
  3. pipeline_run_log -> records run metrics in ops.pipeline_runs & dispatches alerts

Sequential execution guarantees DuckDB never hits concurrent write-lock conflicts.
"""
import json
import os
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import duckdb
from dagster import (
    AssetExecutionContext,
    DefaultScheduleStatus,
    Definitions,
    ScheduleDefinition,
    asset,
    define_asset_job,
)

from alerting.discord_alerts import dispatch_alerts
from ingestion.ingest_logs import ingest_once

REPO_ROOT = Path(__file__).resolve().parents[1]
DBT_DIR = REPO_ROOT / "transforms"


def _dbt_executable() -> str:
    candidate = Path(sys.executable).with_name("dbt.exe" if os.name == "nt" else "dbt")
    return str(candidate) if candidate.exists() else "dbt"


def _parse_dbt_test_counts(dbt_dir: Path) -> tuple[int, int]:
    """Read transforms/target/run_results.json and return (passed, total) dbt tests."""
    results_path = dbt_dir / "target" / "run_results.json"
    if not results_path.exists():
        return 0, 0
    try:
        data = json.loads(results_path.read_text(encoding="utf-8"))
        tests = [r for r in data.get("results", []) if str(r.get("unique_id", "")).startswith("test.")]
        passed = sum(1 for r in tests if r.get("status") == "pass")
        return passed, len(tests)
    except Exception:
        return 0, 0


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
    dbt_tests_passed_count: int = 0,
    dbt_tests_total_count: int = 0,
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
                dbt_tests_passed_count INTEGER DEFAULT 0,
                dbt_tests_total_count INTEGER DEFAULT 0,
                status VARCHAR
            )
            """
        )
        con.execute(
            "ALTER TABLE ops.pipeline_runs ADD COLUMN IF NOT EXISTS dbt_tests_passed_count INTEGER DEFAULT 0"
        )
        con.execute(
            "ALTER TABLE ops.pipeline_runs ADD COLUMN IF NOT EXISTS dbt_tests_total_count INTEGER DEFAULT 0"
        )
        con.execute(
            """
            INSERT OR REPLACE INTO ops.pipeline_runs (
                run_id, started_at, finished_at, duration_sec,
                rows_processed, rows_rejected, rejected_pct,
                dbt_tests_passed, dbt_tests_passed_count, dbt_tests_total_count, status
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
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
                dbt_tests_passed_count,
                dbt_tests_total_count,
                status,
            ],
        )
    finally:
        con.close()


@asset(group_name="logpulse")
def bronze_logs(context: AssetExecutionContext) -> dict:
    """Ingest new log lines into Hive-partitioned Bronze Parquet."""
    started_at = datetime.now(timezone.utc)
    log_dir = Path(os.getenv("LOGPULSE_LOG_DIR", str(REPO_ROOT / "logs")))
    out_dir = Path(os.getenv("LOGPULSE_BRONZE_DIR", str(REPO_ROOT / "data" / "bronze")))
    state_file = Path(
        os.getenv("LOGPULSE_STATE_FILE", str(REPO_ROOT / "data" / "state" / "offsets.json"))
    )

    stats = ingest_once(log_dir=log_dir, out_dir=out_dir, state_path=state_file)
    context.log.info(
        f"Bronze ingest: files={stats.files_scanned} valid={stats.valid_rows} "
        f"rejected={stats.rejected_rows} duration={stats.duration_sec:.2f}s"
    )
    return {
        "started_at": started_at.isoformat(),
        "rows_processed": stats.valid_rows,
        "rows_rejected": stats.rejected_rows,
        "ingest_duration_sec": stats.duration_sec,
    }


@asset(group_name="logpulse")
def dbt_analytics(context: AssetExecutionContext, bronze_logs: dict) -> dict:
    """Run dbt build (Silver + Gold models + all dbt tests) against DuckDB."""
    raw_dir = Path(os.getenv("LOGPULSE_BRONZE_DIR", str(REPO_ROOT / "data" / "bronze"))) / "raw_logs"
    has_parquet = raw_dir.exists() and any(raw_dir.rglob("*.parquet"))
    if not has_parquet:
        context.log.warning(f"No Bronze Parquet files under {raw_dir}; skipping dbt build.")
        return {
            **bronze_logs,
            "dbt_tests_passed": True,
            "dbt_tests_passed_count": 0,
            "dbt_tests_total_count": 0,
            "dbt_skipped": True,
        }

    env = os.environ.copy()
    duckdb_path = Path(
        os.getenv("LOGPULSE_DUCKDB_PATH", str(REPO_ROOT / "data" / "logpulse.duckdb"))
    )
    env["LOGPULSE_DUCKDB_PATH"] = str(duckdb_path)

    raw_glob = (raw_dir / "**" / "*.parquet").as_posix()
    vars_json = json.dumps({"bronze_raw_glob": raw_glob})

    cmd = [
        _dbt_executable(),
        "build",
        "--profiles-dir",
        str(DBT_DIR),
        "--project-dir",
        str(DBT_DIR),
        "--vars",
        vars_json,
    ]
    t0 = time.perf_counter()
    proc = subprocess.run(cmd, cwd=str(DBT_DIR), env=env, capture_output=True, text=True)
    dbt_sec = time.perf_counter() - t0

    if proc.stdout:
        context.log.info(proc.stdout[-2000:])
    if proc.returncode != 0:
        if proc.stderr:
            context.log.error(proc.stderr[-2000:])
        raise RuntimeError(f"dbt build failed with exit code {proc.returncode}")

    passed_count, total_count = _parse_dbt_test_counts(DBT_DIR)
    return {
        **bronze_logs,
        "dbt_tests_passed": True,
        "dbt_tests_passed_count": passed_count,
        "dbt_tests_total_count": total_count,
        "dbt_skipped": False,
        "dbt_duration_sec": dbt_sec,
    }


@asset(group_name="logpulse")
def pipeline_run_log(context: AssetExecutionContext, dbt_analytics: dict) -> dict:
    """Persist run health metrics into DuckDB ops.pipeline_runs and dispatch alerts."""
    finished_at = datetime.now(timezone.utc)
    started_at = datetime.fromisoformat(dbt_analytics["started_at"])
    duration_sec = (finished_at - started_at).total_seconds()
    duckdb_path = Path(
        os.getenv("LOGPULSE_DUCKDB_PATH", str(REPO_ROOT / "data" / "logpulse.duckdb"))
    )

    record_pipeline_run(
        duckdb_path=duckdb_path,
        run_id=context.run_id,
        started_at=started_at,
        finished_at=finished_at,
        duration_sec=duration_sec,
        rows_processed=int(dbt_analytics["rows_processed"]),
        rows_rejected=int(dbt_analytics["rows_rejected"]),
        dbt_tests_passed=bool(dbt_analytics["dbt_tests_passed"]),
        status="SUCCESS",
        dbt_tests_passed_count=int(dbt_analytics.get("dbt_tests_passed_count", 0)),
        dbt_tests_total_count=int(dbt_analytics.get("dbt_tests_total_count", 0)),
    )
    alert_summary = dispatch_alerts(duckdb_path=duckdb_path)
    context.log.info(
        f"Recorded ops.pipeline_runs row for run_id={context.run_id}; alerts={alert_summary}"
    )
    return {
        "run_id": context.run_id,
        "duration_sec": duration_sec,
        "status": "SUCCESS",
        "alerts": alert_summary,
    }


logpulse_pipeline_job = define_asset_job(
    name="logpulse_pipeline_job",
    selection=[bronze_logs, dbt_analytics, pipeline_run_log],
    tags={"dagster/max_retries": 0},
)

logpulse_1m_schedule = ScheduleDefinition(
    job=logpulse_pipeline_job,
    cron_schedule="* * * * *",
    default_status=DefaultScheduleStatus.RUNNING,
)

defs = Definitions(
    assets=[bronze_logs, dbt_analytics, pipeline_run_log],
    jobs=[logpulse_pipeline_job],
    schedules=[logpulse_1m_schedule],
)
