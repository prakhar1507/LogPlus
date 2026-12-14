"""Read-only DuckDB query helpers & Chaos Lab HTTP helpers for LogPulse v2.

Every DuckDB query opens in read_only=True mode inside a short try/finally
block with fast retry-on-lock so Streamlit never blocks Dagster writes.
"""
from __future__ import annotations

import time
from collections.abc import Callable
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import duckdb
import httpx
import pandas as pd

SERVICE_PORTS = {"gateway": 8000, "orders": 8001, "payments": 8002}


def _run_readonly(
    db_path: Path,
    fn: Callable[[duckdb.DuckDBPyConnection], Any],
    retries: int = 3,
    delay_sec: float = 0.15,
) -> tuple[Any, bool]:
    """Run fn(con) in read_only mode. Returns (result, was_locked)."""
    if not db_path.exists():
        return None, False
    for attempt in range(retries):
        con: duckdb.DuckDBPyConnection | None = None
        try:
            con = duckdb.connect(str(db_path), read_only=True)
            con.execute("SET TimeZone = 'UTC'")
            return fn(con), False
        except duckdb.IOException:
            if attempt < retries - 1:
                time.sleep(delay_sec)
        finally:
            if con is not None:
                con.close()
    return None, True


def _table_exists(con: duckdb.DuckDBPyConnection, schema: str, table: str) -> bool:
    row = con.execute(
        "SELECT count(*) FROM information_schema.tables WHERE table_schema = ? AND table_name = ?",
        [schema, table],
    ).fetchone()
    return bool(row and row[0] > 0)


def _column_exists(con: duckdb.DuckDBPyConnection, schema: str, table: str, column: str) -> bool:
    row = con.execute(
        "SELECT count(*) FROM information_schema.columns "
        "WHERE table_schema = ? AND table_name = ? AND column_name = ?",
        [schema, table, column],
    ).fetchone()
    return bool(row and row[0] > 0)


def fetch_dashboard_snapshot(db_path: Path, window_minutes: int = 30) -> dict[str, Any]:
    """Fast 10s-refresh query over Gold & Ops DuckDB tables only (no Parquet scans)."""
    empty: dict[str, Any] = {
        "has_data": False,
        "locked": False,
        "kpis": {
            "events_per_sec": 0.0,
            "latest_reqs": 0,
            "error_rate_1m": 0.0,
            "error_rate_delta": 0.0,
            "p95_latency_ms": 0.0,
            "p95_delta_ms": 0.0,
            "open_incidents": 0,
            "closed_incidents": 0,
            "latest_minute": None,
        },
        "timeseries": pd.DataFrame(),
        "incidents": pd.DataFrame(),
        "top_errors": pd.DataFrame(),
        "pipeline_runs": pd.DataFrame(),
        "service_chain": [],
        "ops": {
            "last_run_at": None,
            "last_ingest_age_sec": None,
            "dbt_tests_passed": None,
            "dbt_tests_passed_count": 0,
            "dbt_tests_total_count": 0,
            "rows_processed_total": 0,
            "rejected_pct": 0.0,
            "avg_duration_sec": 0.0,
            "alerts_sent": 0,
            "last_alert_channel": "none",
            "status": "NO_RUNS",
            "gold_incidents_total": 0,
        },
    }

    def _query(con: duckdb.DuckDBPyConnection) -> dict[str, Any]:
        if not _table_exists(con, "main_gold", "anomalies"):
            return empty

        max_row = con.execute("SELECT max(minute_ts) FROM main_gold.anomalies").fetchone()
        if not max_row or max_row[0] is None:
            return empty
        latest_min: datetime = max_row[0]

        ts_df = con.execute(
            f"""
            SELECT
                minute_ts, service, request_count, error_count, own_error_count,
                error_rate, p95_latency_ms,
                (baseline_error_mean + 3.0 * greatest(coalesce(baseline_error_std, 0.0), 0.01))
                    AS error_threshold,
                (baseline_p95_mean + 3.0 * greatest(coalesce(baseline_p95_std, 0.0), 20.0))
                    AS p95_threshold,
                is_error_anomaly,
                is_latency_anomaly,
                is_anomaly
            FROM main_gold.anomalies
            WHERE minute_ts > ? - INTERVAL '{int(window_minutes)} minutes'
            ORDER BY minute_ts ASC, service ASC
            """,
            [latest_min],
        ).df()

        latest_slice = ts_df[ts_df["minute_ts"] == latest_min] if not ts_df.empty else pd.DataFrame()
        prior_slice = ts_df[ts_df["minute_ts"] < latest_min] if not ts_df.empty else pd.DataFrame()

        total_reqs = int(latest_slice["request_count"].sum()) if not latest_slice.empty else 0
        total_errs = int(latest_slice["error_count"].sum()) if not latest_slice.empty else 0
        err_1m = (total_errs / total_reqs) if total_reqs > 0 else 0.0
        p95_1m = float(latest_slice["p95_latency_ms"].max()) if not latest_slice.empty else 0.0

        base_err = (
            float(prior_slice["error_count"].sum() / prior_slice["request_count"].sum())
            if not prior_slice.empty and prior_slice["request_count"].sum() > 0
            else err_1m
        )
        base_p95 = (
            float(prior_slice.groupby("minute_ts")["p95_latency_ms"].max().mean())
            if not prior_slice.empty
            else p95_1m
        )

        inc_df = pd.DataFrame()
        if _table_exists(con, "main_gold", "incidents"):
            inc_df = con.execute(
                """
                SELECT incident_id, severity, status, root_service, affected_services,
                       anomaly_kind, peak_error_rate, peak_p95_latency_ms,
                       top_fingerprint, start_ts, end_ts
                FROM main_gold.incidents
                ORDER BY start_ts DESC
                LIMIT 20
                """
            ).df()

        open_count = int((inc_df["status"] == "OPEN").sum()) if not inc_df.empty else 0
        closed_count = int((inc_df["status"] == "CLOSED").sum()) if not inc_df.empty else 0
        open_roots = (
            set(inc_df.loc[inc_df["status"] == "OPEN", "root_service"].tolist())
            if not inc_df.empty
            else set()
        )

        chain: list[dict[str, Any]] = []
        for svc in ("gateway", "orders", "payments"):
            row_df = latest_slice[latest_slice["service"] == svc] if not latest_slice.empty else pd.DataFrame()
            if row_df.empty:
                chain.append(
                    {
                        "service": svc,
                        "state": "No Data",
                        "error_rate": 0.0,
                        "own_error_rate": 0.0,
                        "p95_latency_ms": 0.0,
                        "request_count": 0,
                    }
                )
                continue
            r = row_df.iloc[0]
            reqs = int(r["request_count"])
            own_rate = (int(r["own_error_count"]) / reqs) if reqs > 0 else 0.0
            state = "Failing (Root)" if svc in open_roots else ("Degraded" if bool(r["is_anomaly"]) else "Healthy")
            chain.append(
                {
                    "service": svc,
                    "state": state,
                    "error_rate": float(r["error_rate"]),
                    "own_error_rate": own_rate,
                    "p95_latency_ms": float(r["p95_latency_ms"]),
                    "request_count": reqs,
                }
            )

        top_errors_df = pd.DataFrame()
        if _table_exists(con, "main_silver", "error_fingerprints"):
            top_errors_df = con.execute(
                f"""
                SELECT template, service, count(*) AS error_count
                FROM main_silver.error_fingerprints
                WHERE minute_ts > ? - INTERVAL '{int(window_minutes)} minutes'
                GROUP BY template, service
                ORDER BY error_count DESC
                LIMIT 10
                """,
                [latest_min],
            ).df()

        ops = dict(empty["ops"])
        ops["gold_incidents_total"] = len(inc_df)

        runs_df = pd.DataFrame()
        if _table_exists(con, "ops", "pipeline_runs"):
            has_counts = _column_exists(con, "ops", "pipeline_runs", "dbt_tests_passed_count")
            counts_sel = (
                "dbt_tests_passed_count, dbt_tests_total_count"
                if has_counts
                else "0 AS dbt_tests_passed_count, 0 AS dbt_tests_total_count"
            )
            run_row = con.execute(
                f"SELECT started_at, dbt_tests_passed, {counts_sel}, status "
                "FROM ops.pipeline_runs ORDER BY started_at DESC LIMIT 1"
            ).fetchone()
            agg_row = con.execute(
                "SELECT coalesce(sum(rows_processed), 0), coalesce(sum(rows_rejected), 0), "
                "coalesce(avg(duration_sec), 0.0) FROM ops.pipeline_runs"
            ).fetchone()
            runs_df = con.execute(
                f"SELECT started_at, duration_sec, rows_processed, rows_rejected, "
                f"rejected_pct, dbt_tests_passed, {counts_sel}, status "
                "FROM ops.pipeline_runs ORDER BY started_at DESC LIMIT 10"
            ).df()
            if run_row:
                last_dt = run_row[0]
                ops["last_run_at"] = last_dt
                ops["last_ingest_age_sec"] = round(max(0.0, (datetime.now(timezone.utc) - last_dt).total_seconds()), 1)
                ops["dbt_tests_passed"] = bool(run_row[1])
                ops["dbt_tests_passed_count"] = int(run_row[2] or 0)
                ops["dbt_tests_total_count"] = int(run_row[3] or 0)
                ops["status"] = str(run_row[4])
            if agg_row:
                total_proc, total_rej = int(agg_row[0]), int(agg_row[1])
                total_all = total_proc + total_rej
                ops["rows_processed_total"] = total_proc
                ops["rejected_pct"] = round((total_rej / total_all) * 100.0, 2) if total_all > 0 else 0.0
                ops["avg_duration_sec"] = round(float(agg_row[2]), 2)

        if _table_exists(con, "ops", "alert_log"):
            alert_row = con.execute(
                "SELECT count(*), max(channel) FROM ops.alert_log WHERE status IN ('SENT', 'DRY_RUN')"
            ).fetchone()
            if alert_row:
                ops["alerts_sent"] = int(alert_row[0])
                ops["last_alert_channel"] = str(alert_row[1] or "none")

        return {
            "has_data": True,
            "locked": False,
            "kpis": {
                "events_per_sec": round(total_reqs / 60.0, 2),
                "latest_reqs": total_reqs,
                "error_rate_1m": err_1m,
                "error_rate_delta": err_1m - base_err,
                "p95_latency_ms": round(p95_1m, 1),
                "p95_delta_ms": round(p95_1m - base_p95, 1),
                "open_incidents": open_count,
                "closed_incidents": closed_count,
                "latest_minute": latest_min,
            },
            "timeseries": ts_df,
            "incidents": inc_df,
            "top_errors": top_errors_df,
            "pipeline_runs": runs_df,
            "service_chain": chain,
            "ops": ops,
        }

    result, was_locked = _run_readonly(db_path, _query)
    if was_locked:
        return {**empty, "locked": True}
    return result if result is not None else empty


def fetch_heavy_ops_stats(db_path: Path, bronze_dir: Path | None = None) -> dict[str, Any]:
    """Heavier Bronze/Silver/DLQ scans (intended to be cached for 60s in Streamlit)."""
    resolved_bronze = bronze_dir or (db_path.parent / "bronze")
    out: dict[str, Any] = {
        "bronze_rows": 0,
        "silver_rows": 0,
        "dlq_total_rows": 0,
        "dlq_reasons": pd.DataFrame(),
        "dlq_recent": pd.DataFrame(),
    }

    def _query(con: duckdb.DuckDBPyConnection) -> dict[str, Any]:
        if _table_exists(con, "main_silver", "stg_logs"):
            out["silver_rows"] = int(con.execute("SELECT count(*) FROM main_silver.stg_logs").fetchone()[0])

        raw_files = list((resolved_bronze / "raw_logs").rglob("*.parquet"))
        if raw_files:
            raw_glob = (resolved_bronze / "raw_logs" / "**" / "*.parquet").as_posix()
            out["bronze_rows"] = int(
                con.execute(f"SELECT count(*) FROM read_parquet('{raw_glob}', hive_partitioning=true)").fetchone()[0]
            )

        rej_files = list((resolved_bronze / "rejected_logs").rglob("*.parquet"))
        if rej_files:
            rej_glob = (resolved_bronze / "rejected_logs" / "**" / "*.parquet").as_posix()
            out["dlq_total_rows"] = int(
                con.execute(f"SELECT count(*) FROM read_parquet('{rej_glob}', hive_partitioning=true)").fetchone()[0]
            )
            out["dlq_reasons"] = con.execute(
                f"SELECT error_reason, count(*) AS cnt FROM read_parquet('{rej_glob}', hive_partitioning=true) "
                "GROUP BY error_reason ORDER BY cnt DESC LIMIT 10"
            ).df()
            out["dlq_recent"] = con.execute(
                f"SELECT ingested_at, source_file, error_reason, raw_line "
                f"FROM read_parquet('{rej_glob}', hive_partitioning=true) "
                "ORDER BY ingested_at DESC LIMIT 10"
            ).df()
        return out

    res, _ = _run_readonly(db_path, _query)
    return res if isinstance(res, dict) else out


def fetch_incident_traces(
    db_path: Path,
    start_ts: Any,
    end_ts: Any,
    root_service: str = "payments",
    anomaly_kind: str = "error_burst",
) -> pd.DataFrame:
    """Fetch 1 matching trace_id journey on root_service ordered gateway -> orders -> payments."""
    def _query(con: duckdb.DuckDBPyConnection) -> pd.DataFrame:
        if not _table_exists(con, "main_silver", "stg_logs"):
            return pd.DataFrame()
        if anomaly_kind == "latency_spike":
            target_sql = """
                SELECT trace_id
                FROM main_silver.stg_logs
                WHERE minute_ts BETWEEN ? AND ? AND service = ?
                ORDER BY latency_ms DESC, ts DESC
                LIMIT 1
            """
        else:
            target_sql = """
                SELECT trace_id
                FROM main_silver.stg_logs
                WHERE minute_ts BETWEEN ? AND ? AND service = ? AND status >= 500
                ORDER BY (CASE WHEN status = 500 THEN 0 ELSE 1 END), ts DESC
                LIMIT 1
            """
        return con.execute(
            f"""
            WITH target_trace AS ({target_sql})
            SELECT l.trace_id, l.ts, l.service, l.level, l.status, l.latency_ms, l.msg
            FROM main_silver.stg_logs AS l
            JOIN target_trace AS t ON t.trace_id = l.trace_id
            ORDER BY
                CASE l.service WHEN 'gateway' THEN 1 WHEN 'orders' THEN 2 WHEN 'payments' THEN 3 ELSE 4 END,
                l.ts ASC
            """,
            [start_ts, end_ts, root_service],
        ).df()

    res, _ = _run_readonly(db_path, _query)
    return res if isinstance(res, pd.DataFrame) else pd.DataFrame()


def probe_services_health() -> list[dict[str, Any]]:
    """Probe localhost:8000-8002 /health endpoints with a fast 0.25s timeout."""
    results: list[dict[str, Any]] = []
    for svc, port in SERVICE_PORTS.items():
        try:
            resp = httpx.get(f"http://localhost:{port}/health", timeout=0.25)
            if resp.status_code == 200:
                chaos = resp.json().get("chaos", {})
                results.append(
                    {
                        "service": svc,
                        "port": port,
                        "online": True,
                        "error_rate": float(chaos.get("error_rate", 0.0)),
                        "extra_latency_ms": int(chaos.get("extra_latency_ms", 0)),
                    }
                )
                continue
        except Exception:
            pass
        results.append({"service": svc, "port": port, "online": False, "error_rate": 0.0, "extra_latency_ms": 0})
    return results


def trigger_chaos(error_rate: float | None = None, extra_latency_ms: int = 0) -> tuple[bool, str]:
    """Call POST http://localhost:8002/admin/chaos on payments."""
    params: dict[str, Any] = {"extra_latency_ms": extra_latency_ms}
    if error_rate is not None:
        params["error_rate"] = error_rate
    try:
        resp = httpx.post("http://localhost:8002/admin/chaos", params=params, timeout=2.0)
        if resp.status_code == 200:
            return True, f"payments chaos updated: {resp.json()}"
        return False, f"HTTP {resp.status_code}"
    except Exception as exc:
        return False, f"Could not reach payments (:8002): {exc}"
