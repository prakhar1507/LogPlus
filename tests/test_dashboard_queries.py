"""Unit tests for the Streamlit Dual-Lens DuckDB query layer."""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
from pathlib import Path

import duckdb

from dashboard.queries import fetch_dashboard_snapshot
from orchestration.pipeline_schedule import record_pipeline_run


def test_fetch_dashboard_snapshot_missing_db(tmp_path: Path):
    snap = fetch_dashboard_snapshot(tmp_path / "missing.duckdb")
    assert snap["has_data"] is False
    assert snap["locked"] is False
    assert snap["kpis"]["open_incidents"] == 0


def test_fetch_dashboard_snapshot_returns_locked_on_io_error(tmp_path: Path, monkeypatch):
    db_path = tmp_path / "locked.duckdb"
    db_path.write_bytes(b"placeholder")

    def fake_connect(*args, **kwargs):
        raise duckdb.IOException("Cannot open file: used by another process")

    monkeypatch.setattr("dashboard.queries.duckdb.connect", fake_connect)
    monkeypatch.setattr("dashboard.queries.time.sleep", lambda *_: None)

    snap = fetch_dashboard_snapshot(db_path)
    assert snap["has_data"] is False
    assert snap["locked"] is True


def test_fetch_dashboard_snapshot_reads_kpis_chain_and_ops(tmp_path: Path):
    db_path = tmp_path / "dash_test.duckdb"
    con = duckdb.connect(str(db_path))
    con.execute("CREATE SCHEMA main_gold")
    con.execute(
        """
        CREATE TABLE main_gold.anomalies (
            service VARCHAR,
            minute_ts TIMESTAMPTZ,
            request_count BIGINT,
            error_count BIGINT,
            own_error_count BIGINT,
            error_rate DOUBLE,
            p95_latency_ms DOUBLE,
            baseline_error_mean DOUBLE,
            baseline_error_std DOUBLE,
            baseline_p95_mean DOUBLE,
            baseline_p95_std DOUBLE,
            is_anomaly BOOLEAN
        )
        """
    )
    con.execute(
        """
        CREATE TABLE main_gold.incidents (
            incident_id VARCHAR,
            severity VARCHAR,
            status VARCHAR,
            root_service VARCHAR,
            affected_services VARCHAR,
            anomaly_kind VARCHAR,
            peak_error_rate DOUBLE,
            peak_p95_latency_ms DOUBLE,
            top_fingerprint VARCHAR,
            start_ts TIMESTAMPTZ,
            end_ts TIMESTAMPTZ
        )
        """
    )

    t0 = datetime(2026, 12, 10, 12, 0, 0, tzinfo=timezone.utc)
    t1 = t0 + timedelta(minutes=1)
    for ts, err_cnt, own_cnt, rate, is_anom in (
        (t0, 1, 0, 0.0167, False),
        (t1, 24, 24, 0.40, True),
    ):
        for svc in ("gateway", "orders", "payments"):
            con.execute(
                """
                INSERT INTO main_gold.anomalies VALUES (
                    ?, ?, 60, ?, ?, ?, 120.0, 0.01, 0.01, 100.0, 15.0, ?
                )
                """,
                [svc, ts, err_cnt, own_cnt if svc == "payments" else 0, rate, is_anom],
            )

    con.execute(
        """
        INSERT INTO main_gold.incidents VALUES (
            'inc-abc123', 'SEV-1', 'OPEN', 'payments', 'gateway,orders,payments',
            'error_burst', 0.40, 120.0, 'Upstream returned 503 for user <ID>', ?, ?
        )
        """,
        [t1, t1],
    )
    con.close()

    record_pipeline_run(
        duckdb_path=db_path,
        run_id="r1",
        started_at=t1,
        finished_at=t1 + timedelta(seconds=3),
        duration_sec=3.0,
        rows_processed=180,
        rows_rejected=1,
        dbt_tests_passed=True,
        status="SUCCESS",
    )

    snap = fetch_dashboard_snapshot(db_path, window_minutes=30)
    assert snap["has_data"] is True
    assert snap["kpis"]["events_per_sec"] == 3.0  # 180 reqs in latest minute / 60s
    assert snap["kpis"]["p95_delta_ms"] == 0.0  # max(120) vs prior per-min max(120)
    assert snap["kpis"]["open_incidents"] == 1
    assert len(snap["service_chain"]) == 3
    payments_node = [n for n in snap["service_chain"] if n["service"] == "payments"][0]
    assert payments_node["state"] == "Failing (Root)"
    assert snap["ops"]["dbt_tests_passed"] is True
    assert snap["ops"]["rows_processed_total"] == 180
    assert snap["ops"]["rejected_pct"] == 0.55  # 1 / (180 + 1) = 0.55%
