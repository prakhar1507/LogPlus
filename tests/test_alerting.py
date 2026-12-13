"""Unit tests for idempotent Discord webhook alerting and ops.alert_log."""
from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path

import duckdb

from alerting.discord_alerts import dispatch_alerts


def _seed_incidents_db(db_path: Path, status: str = "OPEN") -> None:
    con = duckdb.connect(str(db_path))
    con.execute("CREATE SCHEMA IF NOT EXISTS main_gold")
    con.execute(
        """
        CREATE TABLE main_gold.incidents (
            incident_id VARCHAR,
            status VARCHAR,
            root_service VARCHAR,
            affected_services VARCHAR,
            anomaly_kind VARCHAR,
            severity VARCHAR,
            start_ts TIMESTAMPTZ,
            end_ts TIMESTAMPTZ,
            peak_error_rate DOUBLE,
            peak_p95_latency_ms DOUBLE,
            top_fingerprint VARCHAR
        )
        """
    )
    t0 = datetime(2026, 12, 10, 12, 0, 0, tzinfo=timezone.utc)
    t1 = datetime(2026, 12, 10, 12, 5, 0, tzinfo=timezone.utc)
    con.execute(
        """
        INSERT INTO main_gold.incidents VALUES (
            'inc-001', ?, 'payments', 'gateway,orders,payments',
            'error_burst', 'SEV-1', ?, ?, 0.45, 295.0,
            'Upstream returned 503 for user <ID>'
        )
        """,
        [status, t0, t1],
    )
    con.close()


def test_open_incident_sends_once_and_deduplicates(tmp_path: Path, monkeypatch):
    db_path = tmp_path / "alert_test.duckdb"
    _seed_incidents_db(db_path, status="OPEN")

    calls: list[dict] = []

    class DummyResp:
        status_code = 204

    def fake_post(url, json, timeout):
        calls.append({"url": url, "json": json, "timeout": timeout})
        return DummyResp()

    monkeypatch.setattr("alerting.discord_alerts.httpx.post", fake_post)

    # First run: sends 1 OPENED alert
    res1 = dispatch_alerts(db_path, webhook_url="https://discord.example/webhook")
    assert res1 == {"opened_sent": 1, "resolved_sent": 0, "failed": 0}
    assert len(calls) == 1
    assert "[SEV-1]" in calls[0]["json"]["embeds"][0]["title"]

    # Second run while still OPEN: must NOT spam duplicate
    res2 = dispatch_alerts(db_path, webhook_url="https://discord.example/webhook")
    assert res2 == {"opened_sent": 0, "resolved_sent": 0, "failed": 0}
    assert len(calls) == 1


def test_closed_incident_sends_resolved_once(tmp_path: Path, monkeypatch):
    db_path = tmp_path / "alert_resolve.duckdb"
    _seed_incidents_db(db_path, status="OPEN")

    calls: list[dict] = []

    class DummyResp:
        status_code = 204

    monkeypatch.setattr(
        "alerting.discord_alerts.httpx.post",
        lambda url, json, timeout: (calls.append(json), DummyResp())[1],
    )

    dispatch_alerts(db_path, webhook_url="https://discord.example/webhook")

    # Mark incident CLOSED in DuckDB
    con = duckdb.connect(str(db_path))
    con.execute("UPDATE main_gold.incidents SET status = 'CLOSED'")
    con.close()

    res = dispatch_alerts(db_path, webhook_url="https://discord.example/webhook")
    assert res == {"opened_sent": 0, "resolved_sent": 1, "failed": 0}
    assert len(calls) == 2
    assert "[RESOLVED]" in calls[1]["embeds"][0]["title"]

    # Re-run after RESOLVED: no duplicates
    res2 = dispatch_alerts(db_path, webhook_url="https://discord.example/webhook")
    assert res2 == {"opened_sent": 0, "resolved_sent": 0, "failed": 0}
    assert len(calls) == 2


def test_empty_webhook_uses_console_dry_run_and_logs(tmp_path: Path, capsys):
    db_path = tmp_path / "alert_dryrun.duckdb"
    _seed_incidents_db(db_path, status="OPEN")

    res = dispatch_alerts(db_path, webhook_url="")
    assert res == {"opened_sent": 1, "resolved_sent": 0, "failed": 0}
    out = capsys.readouterr().out
    assert "[alert:dry-run]" in out

    con = duckdb.connect(str(db_path), read_only=True)
    row = con.execute("SELECT event_type, channel, status FROM ops.alert_log").fetchone()
    con.close()
    assert row == ("OPENED", "console", "DRY_RUN")


def test_webhook_failure_does_not_crash_pipeline(tmp_path: Path, monkeypatch):
    db_path = tmp_path / "alert_fail.duckdb"
    _seed_incidents_db(db_path, status="OPEN")

    def boom(*args, **kwargs):
        raise RuntimeError("network timeout")

    monkeypatch.setattr("alerting.discord_alerts.httpx.post", boom)

    res = dispatch_alerts(db_path, webhook_url="https://discord.example/webhook")
    assert res == {"opened_sent": 0, "resolved_sent": 0, "failed": 1}
