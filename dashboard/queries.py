"""Read-only DuckDB query helpers for the LogPulse Dual-Lens dashboard.

Every query opens DuckDB in read_only=True mode inside a short try/finally
block with a 3-attempt retry on lock so Streamlit never blocks Dagster writes.
"""
from __future__ import annotations

import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable

import duckdb
import pandas as pd


def _run_readonly(
    db_path: Path,
    fn: Callable[[duckdb.DuckDBPyConnection], Any],
    retries: int = 8,
    delay_sec: float = 0.25,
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
        """
        SELECT count(*)
        FROM information_schema.tables
        WHERE table_schema = ? AND table_name = ?
        """,
        [schema, table],
    ).fetchone()
    return bool(row and row[0] > 0)


def fetch_dashboard_snapshot(db_path: Path, window_minutes: int = 30) -> dict[str, Any]:
    """Load KPIs, 30-min service time series, incidents, and pipeline ops metrics."""
    empty = {
        "has_data": False,
        "locked": False,
        "kpis": {
            "events_per_sec": 0.0,
            "error_rate_1m": 0.0,
            "error_rate_delta": 0.0,
            "p95_latency_ms": 0.0,
            "p95_delta_ms": 0.0,
            "open_incidents": 0,
            "latest_minute": None,
        },
        "timeseries": pd.DataFrame(),
        "incidents": pd.DataFrame(),
        "service_chain": [],
        "ops": {
            "last_run_at": None,
            "last_ingest_age_sec": None,
            "dbt_tests_passed": None,
            "rows_processed_total": 0,
            "rejected_pct": 0.0,
            "alerts_sent": 0,
            "last_alert_channel": "none",
            "status": "NO_RUNS",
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
                minute_ts,
                service,
                request_count,
                error_count,
                own_error_count,
                error_rate,
                p95_latency_ms,
                baseline_error_mean,
                baseline_error_std,
                baseline_p95_mean,
                baseline_p95_std,
                (baseline_error_mean + 3.0 * greatest(coalesce(baseline_error_std, 0.0), 0.01))
                    AS error_threshold,
                (baseline_p95_mean + 3.0 * greatest(coalesce(baseline_p95_std, 0.0), 20.0))
                    AS p95_threshold,
                is_anomaly
            FROM main_gold.anomalies
            WHERE minute_ts > ? - INTERVAL '{int(window_minutes)} minutes'
            ORDER BY minute_ts ASC, service ASC
            """,
            [latest_min],
        ).df()

        # Latest minute KPIs + baseline deltas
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

        # Incidents
        if _table_exists(con, "main_gold", "incidents"):
            inc_df = con.execute(
                """
                SELECT
                    incident_id,
                    severity,
                    status,
                    root_service,
                    affected_services,
                    anomaly_kind,
                    peak_error_rate,
                    peak_p95_latency_ms,
                    top_fingerprint,
                    start_ts,
                    end_ts
                FROM main_gold.incidents
                ORDER BY start_ts DESC
                LIMIT 20
                """
            ).df()
        else:
            inc_df = pd.DataFrame()

        open_count = int((inc_df["status"] == "OPEN").sum()) if not inc_df.empty else 0
        open_roots = (
            set(inc_df.loc[inc_df["status"] == "OPEN", "root_service"].tolist())
            if not inc_df.empty
            else set()
        )

        # Service chain cards (gateway -> orders -> payments)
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
            is_anom = bool(r["is_anomaly"])
            if svc in open_roots:
                state = "Failing (Root)"
            elif is_anom:
                state = "Degraded"
            else:
                state = "Healthy"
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

        # Ops metrics (pipeline_runs + alert_log)
        ops = dict(empty["ops"])
        if _table_exists(con, "ops", "pipeline_runs"):
            run_row = con.execute(
                """
                SELECT started_at, dbt_tests_passed, status
                FROM ops.pipeline_runs
                ORDER BY started_at DESC
                LIMIT 1
                """
            ).fetchone()
            agg_row = con.execute(
                """
                SELECT coalesce(sum(rows_processed), 0), coalesce(sum(rows_rejected), 0)
                FROM ops.pipeline_runs
                """
            ).fetchone()
            if run_row:
                last_dt = run_row[0]
                age_sec = max(0.0, (datetime.now(timezone.utc) - last_dt).total_seconds())
                ops["last_run_at"] = last_dt
                ops["last_ingest_age_sec"] = round(age_sec, 1)
                ops["dbt_tests_passed"] = bool(run_row[1])
                ops["status"] = str(run_row[2])
            if agg_row:
                total_proc = int(agg_row[0])
                total_rej = int(agg_row[1])
                total_all = total_proc + total_rej
                ops["rows_processed_total"] = total_proc
                ops["rejected_pct"] = round((total_rej / total_all) * 100.0, 2) if total_all > 0 else 0.0

        if _table_exists(con, "ops", "alert_log"):
            alert_row = con.execute(
                """
                SELECT count(*), max(channel)
                FROM ops.alert_log
                WHERE status IN ('SENT', 'DRY_RUN')
                """
            ).fetchone()
            if alert_row:
                ops["alerts_sent"] = int(alert_row[0])
                ops["last_alert_channel"] = str(alert_row[1] or "none")

        return {
            "has_data": True,
            "locked": False,
            "kpis": {
                "events_per_sec": round(total_reqs / 60.0, 2),
                "error_rate_1m": err_1m,
                "error_rate_delta": err_1m - base_err,
                "p95_latency_ms": round(p95_1m, 1),
                "p95_delta_ms": round(p95_1m - base_p95, 1),
                "open_incidents": open_count,
                "latest_minute": latest_min,
            },
            "timeseries": ts_df,
            "incidents": inc_df,
            "service_chain": chain,
            "ops": ops,
        }

    result, was_locked = _run_readonly(db_path, _query)
    if was_locked:
        return {**empty, "locked": True}
    return result if result is not None else empty
