"""Idempotent Discord webhook alerting for LogPulse Gold incidents."""
from __future__ import annotations

import os
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import duckdb
import httpx
from dotenv import load_dotenv

COLORS = {"SEV-1": 0xEF4444, "SEV-2": 0xF59E0B, "SEV-3": 0x3B82F6, "RESOLVED": 0x10B981}
INCIDENT_COLS = (
    "incident_id", "status", "root_service", "affected_services", "anomaly_kind",
    "severity", "start_ts", "end_ts", "peak_error_rate", "peak_p95_latency_ms", "top_fingerprint",
)


def _format_ist(ts: Any) -> str:
    if isinstance(ts, str):
        ts = datetime.fromisoformat(ts.replace("Z", "+00:00"))
    if isinstance(ts, datetime):
        dt = ts.replace(tzinfo=timezone.utc) if ts.tzinfo is None else ts
        return dt.astimezone(ZoneInfo("Asia/Kolkata")).strftime("%Y-%m-%d %H:%M IST")
    return str(ts)


def build_discord_payload(inc: dict[str, Any], event_type: str) -> dict[str, Any]:
    """Build a Discord webhook JSON payload with a color-coded embed."""
    resolved = event_type == "RESOLVED"
    sev = inc["severity"]
    title = (
        f"[RESOLVED] {sev} Incident on {inc['root_service']}"
        if resolved
        else f"[{sev}] {inc['anomaly_kind']} detected on {inc['root_service']}"
    )
    fields = [
        ("Root Service", f"`{inc['root_service']}`", True),
        ("Affected", f"`{inc['affected_services']}`", True),
        ("Severity", sev, True),
        ("Peak Error Rate", f"{inc['peak_error_rate'] * 100:.1f}%", True),
        ("Peak p95 Latency", f"{inc['peak_p95_latency_ms']:.0f} ms", True),
        ("Started (IST)", _format_ist(inc["start_ts"]), True),
        ("Top Error Fingerprint", f"`{inc['top_fingerprint']}`", False),
    ]
    return {
        "username": "LogPulse Alerts",
        "embeds": [{
            "title": title,
            "color": COLORS["RESOLVED"] if resolved else COLORS.get(sev, 0x3B82F6),
            "fields": [{"name": k, "value": v, "inline": inl} for k, v, inl in fields],
            "footer": {"text": f"incident_id={inc['incident_id'][:12]}"},
        }],
    }


def _send_notification(webhook_url: str, inc: dict[str, Any], event_type: str) -> tuple[str, str]:
    payload = build_discord_payload(inc, event_type)
    if not webhook_url:
        print(
            f"[alert:dry-run] {payload['embeds'][0]['title']} | affected={inc['affected_services']} "
            f"| err={inc['peak_error_rate']:.1%} | p95={inc['peak_p95_latency_ms']:.0f}ms "
            f"| {inc['top_fingerprint']}"
        )
        return "console", "DRY_RUN"
    try:
        resp = httpx.post(webhook_url, json=payload, timeout=5.0)
        return ("discord", "SENT") if resp.status_code < 400 else ("discord", "FAILED")
    except Exception as exc:
        print(f"[alert:error] Failed to post Discord webhook: {exc}")
        return "discord", "FAILED"


def _fetch_pending(con: duckdb.DuckDBPyConnection, event_type: str) -> list[tuple]:
    status_filter = "OPEN" if event_type == "OPENED" else "CLOSED"
    extra_check = (
        ""
        if event_type == "OPENED"
        else "AND EXISTS (SELECT 1 FROM ops.alert_log a WHERE a.incident_id = i.incident_id "
        "AND a.event_type = 'OPENED' AND a.status IN ('SENT', 'DRY_RUN'))"
    )
    return con.execute(
        f"""
        SELECT {", ".join(INCIDENT_COLS)}
        FROM main_gold.incidents AS i
        WHERE i.status = ?
          {extra_check}
          AND NOT EXISTS (
              SELECT 1 FROM ops.alert_log AS a
              WHERE a.incident_id = i.incident_id AND a.event_type = ? AND a.status IN ('SENT', 'DRY_RUN')
          )
        ORDER BY i.start_ts ASC
        """,
        [status_filter, event_type],
    ).fetchall()


def dispatch_alerts(duckdb_path: Path, webhook_url: str | None = None) -> dict[str, int]:
    """Check Gold incidents and send any unsent OPENED or RESOLVED notifications."""
    load_dotenv()
    url = os.getenv("DISCORD_WEBHOOK_URL", "").strip() if webhook_url is None else webhook_url.strip()
    if not duckdb_path.exists():
        return {"opened_sent": 0, "resolved_sent": 0, "failed": 0}

    con = duckdb.connect(str(duckdb_path))
    con.execute("SET TimeZone = 'UTC'")
    counts = {"opened_sent": 0, "resolved_sent": 0, "failed": 0}
    try:
        con.execute("CREATE SCHEMA IF NOT EXISTS ops")
        con.execute(
            "CREATE TABLE IF NOT EXISTS ops.alert_log "
            "(incident_id VARCHAR, event_type VARCHAR, channel VARCHAR, sent_at TIMESTAMPTZ, "
            "status VARCHAR, PRIMARY KEY (incident_id, event_type))"
        )
        exists = con.execute(
            "SELECT count(*) FROM information_schema.tables "
            "WHERE table_schema = 'main_gold' AND table_name = 'incidents'"
        ).fetchone()
        if not exists or exists[0] == 0:
            return counts

        now_utc = datetime.now(timezone.utc)
        for event_type in ("OPENED", "RESOLVED"):
            for row in _fetch_pending(con, event_type):
                inc = dict(zip(INCIDENT_COLS, row, strict=True))
                channel, status = _send_notification(url, inc, event_type)
                con.execute(
                    "INSERT OR REPLACE INTO ops.alert_log VALUES (?, ?, ?, ?, ?)",
                    [inc["incident_id"], event_type, channel, now_utc, status],
                )
                if status == "FAILED":
                    counts["failed"] += 1
                else:
                    counts["opened_sent" if event_type == "OPENED" else "resolved_sent"] += 1
    finally:
        con.close()
    return counts
