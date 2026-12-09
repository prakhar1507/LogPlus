"""Dagster definitions for LogPulse micro-batch orchestration.

Runs a single sequential asset job on a 1-minute schedule:
  1. bronze_logs     -> incremental byte-offset ingestion to Bronze Parquet
  2. dbt_analytics   -> dbt build (Silver + Gold models & all data-quality tests)
  3. pipeline_run_log -> records run metrics into DuckDB ops.pipeline_runs

Sequential execution + max_concurrent=1 guarantees DuckDB never hits
concurrent write-lock conflicts on Windows.
"""
import json
import os
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

from dagster import (
    AssetExecutionContext,
    DefaultScheduleStatus,
    ScheduleDefinition,
    asset,
    define_asset_job,
    Definitions,
)

from ingestion.ingest import ingest_once
from orchestration.ops_db import record_pipeline_run

REPO_ROOT = Path(__file__).resolve().parents[1]
DBT_DIR = REPO_ROOT / "dbt_project"


def _dbt_executable() -> str:
    candidate = Path(sys.executable).with_name("dbt.exe" if os.name == "nt" else "dbt")
    return str(candidate) if candidate.exists() else "dbt"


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
        return {**bronze_logs, "dbt_tests_passed": True, "dbt_skipped": True}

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

    return {
        **bronze_logs,
        "dbt_tests_passed": True,
        "dbt_skipped": False,
        "dbt_duration_sec": dbt_sec,
    }


@asset(group_name="logpulse")
def pipeline_run_log(context: AssetExecutionContext, dbt_analytics: dict) -> dict:
    """Persist run health metrics into DuckDB ops.pipeline_runs."""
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
    )
    context.log.info(f"Recorded ops.pipeline_runs row for run_id={context.run_id}")
    return {"run_id": context.run_id, "duration_sec": duration_sec, "status": "SUCCESS"}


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
