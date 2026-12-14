"""LogPulse v2 Dual-Lens Live Dashboard (App Observability + Pipeline Ops).

Usage:
    streamlit run dashboard/app.py
"""
from __future__ import annotations

import os
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import altair as alt
import pandas as pd
import streamlit as st
import streamlit.components.v1 as components

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from dashboard.queries import (  # noqa: E402
    fetch_dashboard_snapshot,
    fetch_heavy_ops_stats,
    fetch_incident_traces,
    probe_services_health,
    trigger_chaos,
)

st.set_page_config(
    page_title="LogPulse — Live Observability & Pipeline Ops",
    page_icon="🔥",
    layout="wide",
    initial_sidebar_state="collapsed",
)

st.markdown(
    """
    <style>
    .block-container { padding-top: 1.5rem; padding-bottom: 1rem; }
    [data-testid="stVerticalBlockBorderWrapper"] {
        background-color: #181B20;
        border: 1px solid #2A2F3A;
        border-radius: 12px;
    }
    </style>
    """,
    unsafe_allow_html=True,
)

DEFAULT_DB = Path(os.getenv("LOGPULSE_DUCKDB_PATH", str(REPO_ROOT / "data" / "logpulse.duckdb")))
SERVICE_ROLES = {"gateway": "Front Door", "orders": "Order Desk", "payments": "Cash Register"}
SERVICE_COLORS = alt.Scale(domain=["payments", "orders", "gateway"], range=["#3B82F6", "#F59E0B", "#10B981"])
SCENARIOS = ["Live (DuckDB)", "All Healthy", "Payments Outage", "Payments Slowdown", "Dagster Idle"]
ISSUE_LABELS = {"error_burst": "Error Burst", "latency_spike": "Latency Spike", "both": "Error + Latency"}
REFRESH_INTERVALS: dict[str, int | None] = {"30s": 30, "1m": 60, "2m": 120, "Off": None}


@st.cache_data(ttl=60, show_spinner=False)
def _cached_heavy_ops_stats(db_path_str: str) -> dict[str, Any]:
    return fetch_heavy_ops_stats(Path(db_path_str))


@st.cache_data(ttl=120, show_spinner=False)
def _cached_incident_traces(
    db_path_str: str, start_iso: str, end_iso: str, root_service: str, anomaly_kind: str
) -> pd.DataFrame:
    return fetch_incident_traces(
        Path(db_path_str), pd.Timestamp(start_iso), pd.Timestamp(end_iso), root_service, anomaly_kind
    )


@st.cache_data(ttl=15, show_spinner=False)
def _cached_services_health() -> list[dict[str, Any]]:
    return probe_services_health()


PILL_STYLES = {
    "green": ("#10B981", "rgba(16,185,129,0.45)", "rgba(16,185,129,0.12)"),
    "amber": ("#F59E0B", "rgba(245,158,11,0.45)", "rgba(245,158,11,0.12)"),
    "red": ("#EF4444", "rgba(239,68,68,0.45)", "rgba(239,68,68,0.12)"),
    "muted": ("#9CA3AF", "rgba(156,163,175,0.40)", "rgba(156,163,175,0.10)"),
}


def _pill(label: str, tone: str) -> str:
    fg, border, bg = PILL_STYLES[tone]
    return (
        f"<span style='display:inline-block;padding:2px 8px;border-radius:999px;"
        f"font-size:11px;font-weight:600;color:{fg};border:1px solid {border};"
        f"background:{bg};letter-spacing:0.02em;'>{label}</span>"
    )


def _tz_info(tz_choice: str) -> tuple[str, str]:
    return ("Asia/Kolkata", "IST") if tz_choice == "IST" else ("UTC", "UTC")


def _convert_series(series: pd.Series, tz_name: str) -> pd.Series:
    return pd.to_datetime(series, utc=True).dt.tz_convert(tz_name)


def _format_ts(ts: Any, tz_name: str, fmt: str = "%Y-%m-%d %H:%M") -> str:
    if ts is None:
        return "N/A"
    parsed = pd.Timestamp(ts)
    if parsed.tzinfo is None:
        parsed = parsed.tz_localize("UTC")
    return parsed.tz_convert(tz_name).strftime(fmt)


def _format_age(age_sec: float | None) -> str:
    if age_sec is None:
        return "No runs yet"
    secs = int(max(0, age_sec))
    if secs < 60:
        return f"{secs}s ago"
    mins = secs // 60
    if mins < 60:
        return f"{mins}m ago"
    hours, rem_m = mins // 60, mins % 60
    if hours < 24:
        return f"{hours}h {rem_m}m ago" if rem_m else f"{hours}h ago"
    days, rem_h = hours // 24, hours % 24
    return f"{days}d {rem_h}h ago" if rem_h else f"{days}d ago"


def _format_duration(start_ts: pd.Timestamp, end_ts: pd.Timestamp) -> str:
    mins = max(1, int(round((end_ts - start_ts).total_seconds() / 60.0)) + 1)
    return f"{mins}m"


def _service_diagnosis(node: dict[str, Any]) -> str:
    if node["state"] == "No Data":
        return "Waiting for completed minute data"
    if node["state"] == "Failing (Root)":
        if node["own_error_rate"] >= 0.05:
            return f"Root cause: throwing {node['own_error_rate'] * 100:.0f}% 500 errors directly"
        return f"Root cause: p95 latency spiked to {node['p95_latency_ms']:.0f} ms"
    if node["state"] == "Degraded":
        if node["error_rate"] > node["own_error_rate"] + 0.05:
            return f"Receiving downstream 502s (only {node['own_error_rate'] * 100:.1f}% own errors)"
        return "Elevated errors or latency vs 30m baseline"
    return "Operating normally"


def _build_simulation_snapshot(scenario: str, window_minutes: int) -> tuple[dict[str, Any], dict[str, Any]]:
    """Build deterministic preview snapshots matching all 4 tabs and header pills."""
    now_min = datetime.now(timezone.utc).replace(second=0, microsecond=0) - timedelta(minutes=1)
    rows: list[dict[str, Any]] = []
    for offset in range(window_minutes - 1, -1, -1):
        ts = now_min - timedelta(minutes=offset)
        in_spike = offset < 5
        for svc, base_p95 in (("gateway", 210.0), ("orders", 145.0), ("payments", 85.0)):
            err_rate, p95, own_err, is_anom = 0.01, base_p95, 1, False
            if scenario == "Payments Outage" and in_spike:
                err_rate = 0.42 if svc == "payments" else (0.39 if svc == "orders" else 0.37)
                own_err = 50 if svc == "payments" else 1
                p95, is_anom = base_p95 + 40.0, True
            elif scenario == "Payments Slowdown" and in_spike:
                p95 = 2120.0 if svc == "payments" else (2190.0 if svc == "orders" else 2240.0)
                is_anom = True
            rows.append(
                {
                    "minute_ts": ts,
                    "service": svc,
                    "request_count": 120,
                    "error_count": int(round(120 * err_rate)),
                    "own_error_count": own_err,
                    "error_rate": err_rate,
                    "p95_latency_ms": p95,
                    "error_threshold": 0.045,
                    "p95_threshold": 320.0,
                    "is_error_anomaly": scenario == "Payments Outage" and in_spike,
                    "is_latency_anomaly": scenario == "Payments Slowdown" and in_spike,
                    "is_anomaly": is_anom,
                }
            )
    ts_df = pd.DataFrame(rows)

    incidents: list[dict[str, Any]] = []
    if scenario == "Payments Outage":
        incidents.append(
            {
                "incident_id": "sim-err-001",
                "severity": "SEV-1",
                "status": "OPEN",
                "root_service": "payments",
                "affected_services": "gateway,orders,payments",
                "anomaly_kind": "error_burst",
                "peak_error_rate": 0.42,
                "peak_p95_latency_ms": 250.0,
                "top_fingerprint": "Upstream returned 503 for user <ID>",
                "start_ts": now_min - timedelta(minutes=4),
                "end_ts": now_min,
            }
        )
    elif scenario == "Payments Slowdown":
        incidents.append(
            {
                "incident_id": "sim-lat-002",
                "severity": "SEV-2",
                "status": "OPEN",
                "root_service": "payments",
                "affected_services": "gateway,orders,payments",
                "anomaly_kind": "latency_spike",
                "peak_error_rate": 0.01,
                "peak_p95_latency_ms": 2240.0,
                "top_fingerprint": "Latency spike (no error burst)",
                "start_ts": now_min - timedelta(minutes=4),
                "end_ts": now_min,
            }
        )
    inc_df = pd.DataFrame(incidents)

    is_outage, is_slow = scenario == "Payments Outage", scenario == "Payments Slowdown"
    chain = [
        {
            "service": "gateway",
            "state": "Degraded" if (is_outage or is_slow) else "Healthy",
            "error_rate": 0.37 if is_outage else 0.01,
            "own_error_rate": 0.01,
            "p95_latency_ms": 2240.0 if is_slow else 210.0,
            "request_count": 120,
        },
        {
            "service": "orders",
            "state": "Degraded" if (is_outage or is_slow) else "Healthy",
            "error_rate": 0.39 if is_outage else 0.01,
            "own_error_rate": 0.01,
            "p95_latency_ms": 2190.0 if is_slow else 145.0,
            "request_count": 120,
        },
        {
            "service": "payments",
            "state": "Failing (Root)" if (is_outage or is_slow) else "Healthy",
            "error_rate": 0.42 if is_outage else 0.01,
            "own_error_rate": 0.42 if is_outage else 0.01,
            "p95_latency_ms": 2120.0 if is_slow else 85.0,
            "request_count": 120,
        },
    ]

    top_errors = (
        pd.DataFrame(
            [
                {"template": "Upstream returned 503 for user <ID>", "service": "payments", "error_count": 142},
                {
                    "template": "Downstream call failed (HTTP 500) for order <ID>",
                    "service": "orders",
                    "error_count": 135,
                },
                {
                    "template": "Downstream call failed (HTTP 502) for order <ID>",
                    "service": "gateway",
                    "error_count": 129,
                },
            ]
        )
        if is_outage
        else pd.DataFrame(
            [{"template": "Query failed for order <ID>: deadlock detected", "service": "payments", "error_count": 4}]
        )
    )

    age_sec = 420.0 if scenario == "Dagster Idle" else 18.0
    now_utc = datetime.now(timezone.utc)
    sim_runs = pd.DataFrame(
        [
            {
                "started_at": now_utc - timedelta(seconds=age_sec),
                "duration_sec": 5.4,
                "rows_processed": 588,
                "rows_rejected": 3,
                "rejected_pct": 0.51,
                "dbt_tests_passed": True,
                "dbt_tests_passed_count": 34,
                "dbt_tests_total_count": 34,
                "status": "SUCCESS",
            },
            {
                "started_at": now_utc - timedelta(seconds=age_sec + 60),
                "duration_sec": 5.1,
                "rows_processed": 594,
                "rows_rejected": 2,
                "rejected_pct": 0.34,
                "dbt_tests_passed": True,
                "dbt_tests_passed_count": 34,
                "dbt_tests_total_count": 34,
                "status": "SUCCESS",
            },
        ]
    )

    snap = {
        "has_data": True,
        "locked": False,
        "kpis": {
            "events_per_sec": 6.0,
            "latest_reqs": 360,
            "error_rate_1m": 0.39 if is_outage else 0.01,
            "error_rate_delta": 0.38 if is_outage else 0.0,
            "p95_latency_ms": 2240.0 if is_slow else 210.0,
            "p95_delta_ms": 2030.0 if is_slow else 0.0,
            "open_incidents": len(inc_df),
            "closed_incidents": 3,
            "latest_minute": now_min,
        },
        "timeseries": ts_df,
        "incidents": inc_df,
        "top_errors": top_errors,
        "pipeline_runs": sim_runs,
        "service_chain": chain,
        "ops": {
            "last_run_at": now_utc - timedelta(seconds=age_sec),
            "last_ingest_age_sec": age_sec,
            "dbt_tests_passed": True,
            "dbt_tests_passed_count": 34,
            "dbt_tests_total_count": 34,
            "rows_processed_total": 14820,
            "rejected_pct": 0.50,
            "avg_duration_sec": 5.25,
            "alerts_sent": 4 if (is_outage or is_slow) else 3,
            "last_alert_channel": "discord",
            "status": "SUCCESS",
            "gold_incidents_total": 3 + len(inc_df),
        },
    }
    heavy = {
        "bronze_rows": 608775,
        "silver_rows": 608775,
        "dlq_total_rows": 3057,
        "dlq_reasons": pd.DataFrame([{"error_reason": "invalid_json: Expecting ',' delimiter", "cnt": 3057}]),
        "dlq_recent": pd.DataFrame(
            [
                {
                    "ingested_at": now_utc - timedelta(seconds=age_sec),
                    "source_file": "payments.log",
                    "error_reason": "invalid_json: Expecting ',' delimiter",
                    "raw_line": '{"ts": "2026-12-13T12:30:01Z", "service": "payments"',
                }
            ]
        ),
    }
    return snap, heavy


def _sim_trace_df(scenario: str) -> pd.DataFrame:
    if scenario == "Payments Slowdown":
        rows = [
            ("sim991a2", "gateway", 200, 2240, "gateway request ok for order 48120"),
            ("sim991a2", "orders", 200, 2190, "orders request ok for order 48120"),
            ("sim991a2", "payments", 200, 2120, "payments request ok for order 48120"),
        ]
    else:
        rows = [
            ("sim448b1", "gateway", 502, 148, "Downstream call failed (HTTP 502) for order 73011"),
            ("sim448b1", "orders", 502, 96, "Downstream call failed (HTTP 500) for order 73011"),
            ("sim448b1", "payments", 500, 42, "Upstream returned 503 for user 8038"),
        ]
    return pd.DataFrame(rows, columns=["trace_id", "service", "status", "latency_ms", "msg"])


def _render_heartbeat_bar(ts_df: pd.DataFrame, window_minutes: int, tz_name: str, tz_label: str) -> None:
    """Render a compact Statuspage-style 30m heartbeat bar reusing ts_df."""
    if ts_df.empty:
        return
    hb = ts_df.copy()
    local_ts = _convert_series(hb["minute_ts"], tz_name)
    hb["plot_ts"] = local_ts.dt.tz_localize(None)
    hb["time_disp"] = local_ts.dt.strftime(f"%b %d, %H:%M {tz_label}")
    hb["error_pct"] = (hb["error_rate"] * 100.0).round(2)
    hb["health_status"] = [
        "Error Burst" if err_a else ("Latency Spike" if lat_a else "Healthy")
        for err_a, lat_a in zip(hb["is_error_anomaly"], hb["is_latency_anomaly"], strict=True)
    ]

    uptime_parts: list[str] = []
    for svc in ("gateway", "orders", "payments"):
        sub = hb[hb["service"] == svc]
        if not sub.empty:
            pct = int(round(100.0 * (sub["health_status"] == "Healthy").mean()))
            uptime_parts.append(f"{svc} {pct}%")
    uptime_txt = " · ".join(uptime_parts)

    with st.container(border=True):
        legend_html = (
            "<div style='display:flex;justify-content:space-between;align-items:center;"
            "flex-wrap:wrap;gap:8px;margin-bottom:4px;'>"
            f"<div><strong>Live Service Heartbeat (Last {window_minutes}m)</strong> · "
            f"<span style='color:#9CA3AF;font-size:0.85rem;'>{uptime_txt}</span></div>"
            "<div style='display:flex;gap:12px;font-size:0.8rem;color:#D1D5DB;align-items:center;'>"
            "<span><span style='display:inline-block;width:10px;height:10px;"
            "background:#10B981;border-radius:2px;margin-right:4px;'></span>Healthy</span>"
            "<span><span style='display:inline-block;width:10px;height:10px;"
            "background:#F59E0B;border-radius:2px;margin-right:4px;'></span>Latency Spike</span>"
            "<span><span style='display:inline-block;width:10px;height:10px;"
            "background:#EF4444;border-radius:2px;margin-right:4px;'></span>Error Burst</span>"
            "</div></div>"
        )
        st.markdown(legend_html, unsafe_allow_html=True)
        chart = (
            alt.Chart(hb)
            .mark_rect(cornerRadius=3)
            .encode(
                x=alt.X("yearmonthdatehoursminutes(plot_ts):O", axis=None, scale=alt.Scale(paddingInner=0.20)),
                y=alt.Y(
                    "service:N",
                    sort=["gateway", "orders", "payments"],
                    title=None,
                    scale=alt.Scale(paddingInner=0.35),
                ),
                color=alt.Color(
                    "health_status:N",
                    scale=alt.Scale(
                        domain=["Healthy", "Latency Spike", "Error Burst"],
                        range=["#10B981", "#F59E0B", "#EF4444"],
                    ),
                    legend=None,
                ),
                tooltip=[
                    alt.Tooltip("time_disp:N", title=f"Time ({tz_label})"),
                    alt.Tooltip("service:N", title="Service"),
                    alt.Tooltip("health_status:N", title="Status"),
                    alt.Tooltip("error_pct:Q", title="Error Rate (%)", format=".2f"),
                    alt.Tooltip("p95_latency_ms:Q", title="p95 Latency (ms)", format=".1f"),
                    alt.Tooltip("request_count:Q", title="Requests"),
                ],
            )
            .properties(height=110)
            .configure_view(strokeWidth=0)
        )
        st.altair_chart(chart, use_container_width=True)


def _render_status_banner(inc_df: pd.DataFrame, ops: dict[str, Any], is_sim: bool) -> None:
    prefix = "[SIMULATION PREVIEW] " if is_sim else ""
    open_inc = inc_df[inc_df["status"] == "OPEN"] if not inc_df.empty else pd.DataFrame()
    age_sec = ops["last_ingest_age_sec"]
    if not open_inc.empty:
        kinds = set(open_inc["anomaly_kind"].tolist())
        roots = ", ".join(sorted(set(open_inc["root_service"].tolist())))
        if "error_burst" in kinds or "both" in kinds:
            tone, border_col = "red", "#EF4444"
            badge = _pill("INCIDENT", "red")
            msg = f"{prefix}Active error burst on <strong>{roots}</strong> ({len(open_inc)} open)"
        else:
            tone, border_col = "amber", "#F59E0B"
            badge = _pill("LATENCY", "amber")
            msg = f"{prefix}Active latency spike on <strong>{roots}</strong> ({len(open_inc)} open)"
    elif age_sec is None or age_sec > 120:
        tone, border_col = "amber", "#F59E0B"
        badge = _pill("IDLE", "amber")
        msg = f"{prefix}Pipeline idle ({_format_age(age_sec)}) — start <code>dagster dev</code> for live 1m updates"
    else:
        tone, border_col = "green", "#10B981"
        badge = _pill("LIVE", "green")
        msg = f"{prefix}All 3 services healthy · Pipeline live (last run {_format_age(age_sec)})"

    _ = tone
    st.markdown(
        f"<div style='display:flex;align-items:center;gap:10px;background:#181B20;"
        f"border:1px solid #2A2F3A;border-left:3px solid {border_col};border-radius:10px;"
        f"padding:8px 12px;margin-bottom:6px;font-size:13px;color:#E5E7EB;'>"
        f"{badge}<span>{msg}</span></div>",
        unsafe_allow_html=True,
    )


def _render_incidents_tab(
    inc_df: pd.DataFrame, db_path: Path, is_sim: bool, scenario: str, tz_name: str, tz_label: str
) -> None:
    if inc_df.empty:
        st.info("No incidents detected in the current view.")
        return

    disp = pd.DataFrame(
        {
            "Severity": inc_df["severity"],
            "Status": inc_df["status"],
            "Root Cause": inc_df["root_service"],
            "Issue Type": [ISSUE_LABELS.get(k, k) for k in inc_df["anomaly_kind"]],
            "Peak Impact": [
                f"{p95:,.0f} ms p95" if k == "latency_spike" else f"{err * 100:.1f}% errors"
                for k, err, p95 in zip(
                    inc_df["anomaly_kind"], inc_df["peak_error_rate"], inc_df["peak_p95_latency_ms"], strict=True
                )
            ],
            "Duration": [_format_duration(s, e) for s, e in zip(inc_df["start_ts"], inc_df["end_ts"], strict=True)],
            "Primary Error": [
                "No error burst (slowdown only)" if k == "latency_spike" else fp
                for k, fp in zip(inc_df["anomaly_kind"], inc_df["top_fingerprint"], strict=True)
            ],
            f"Started ({tz_label})": _convert_series(inc_df["start_ts"], tz_name).dt.strftime(
                f"%Y-%m-%d %H:%M {tz_label}"
            ),
        }
    )

    styled = (
        disp.style.map(
            lambda v: (
                "color:#EF4444;font-weight:700;"
                if v == "SEV-1"
                else ("color:#F59E0B;font-weight:700;" if v == "SEV-2" else "color:#3B82F6;")
            ),
            subset=["Severity"],
        )
        .map(
            lambda v: "color:#EF4444;font-weight:700;" if v == "OPEN" else "color:#10B981;font-weight:600;",
            subset=["Status"],
        )
        .map(
            lambda v: "color:#F59E0B;font-weight:600;" if "ms p95" in str(v) else "color:#EF4444;font-weight:600;",
            subset=["Peak Impact"],
        )
    )
    st.dataframe(styled, use_container_width=True, hide_index=True)

    options = {
        f"{r['severity']} | {r['root_service']} | {_format_ts(r['start_ts'], tz_name, '%Y-%m-%d %H:%M')} {tz_label}": r
        for _, r in inc_df.iterrows()
    }
    picked = st.selectbox("Inspect matching trace journey", list(options.keys()))
    if not picked:
        return
    inc_row = options[picked]
    root_svc, kind = str(inc_row["root_service"]), str(inc_row["anomaly_kind"])
    traces_df = (
        _sim_trace_df(scenario)
        if is_sim
        else _cached_incident_traces(
            str(db_path),
            pd.Timestamp(inc_row["start_ts"]).isoformat(),
            pd.Timestamp(inc_row["end_ts"]).isoformat(),
            root_svc,
            kind,
        )
    )

    sev = str(inc_row["severity"])
    sev_accent = "#EF4444" if sev == "SEV-1" else ("#F59E0B" if sev == "SEV-2" else "#3B82F6")
    if kind == "latency_spike":
        summary_txt = (
            f"{root_svc} slowed to {inc_row['peak_p95_latency_ms']:,.0f} ms p95, "
            f"propagating across {inc_row['affected_services']}."
        )
    else:
        summary_txt = (
            f"{root_svc} triggered {inc_row['peak_error_rate'] * 100:.1f}% errors "
            f"({inc_row['top_fingerprint']}), cascading to {inc_row['affected_services']}."
        )

    if traces_df.empty:
        body_html = (
            "<div style='font-size:12px;color:#9CA3AF;'>"
            "No matching trace found in Silver stg_logs for this window.</div>"
        )
    else:
        hop_cards: list[str] = []
        root_msg = ""
        for svc in ("gateway", "orders", "payments"):
            sub = traces_df[traces_df["service"] == svc]
            if sub.empty:
                hop_cards.append(
                    "<div style='background:#111318;border:1px solid #232730;"
                    "border-left:3px solid #4B5563;border-radius:8px;padding:10px 12px;'>"
                    f"<div style='font-size:13px;font-weight:700;color:#F9FAFB;'>{svc}</div>"
                    "<div style='font-size:12px;color:#9CA3AF;margin-top:4px;'>No hop recorded</div>"
                    "</div>"
                )
                continue
            hop = sub.iloc[0]
            status_code = int(hop["status"])
            lat_ms = int(hop["latency_ms"])
            if svc == root_svc and status_code >= 500:
                hop_color, note = "#EF4444", "Root cause"
            elif status_code >= 500:
                hop_color, note = "#F59E0B", "Downstream ripple"
            elif lat_ms >= 1000:
                hop_color = "#EF4444" if svc == root_svc else "#F59E0B"
                note = "Root cause (slow)" if svc == root_svc else "Slow hop"
            else:
                hop_color, note = "#10B981", "Healthy hop"
            if svc == root_svc:
                root_msg = str(hop["msg"])
            hop_cards.append(
                f"<div style='background:#111318;border:1px solid #232730;"
                f"border-left:3px solid {hop_color};border-radius:8px;padding:10px 12px;'>"
                "<div style='display:flex;justify-content:space-between;align-items:center;'>"
                f"<span style='font-size:13px;font-weight:700;color:#F9FAFB;'>{svc}</span>"
                f"<span style='font-size:12px;font-weight:700;color:{hop_color};'>HTTP {status_code}</span>"
                "</div>"
                f"<div style='font-size:12px;color:#9CA3AF;margin-top:4px;'>{lat_ms} ms · {note}</div>"
                "</div>"
            )
        trace_id = str(traces_df.iloc[0]["trace_id"])
        root_line = (
            f"<div style='border-top:1px solid #232730;margin-top:10px;padding-top:8px;"
            f"font-size:12px;color:#9CA3AF;'>"
            f"Root log (<code>{trace_id}</code>): <span style='color:#E5E7EB;'>{root_msg}</span></div>"
            if root_msg
            else ""
        )
        body_html = (
            "<div style='display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:8px;'>"
            + "".join(hop_cards)
            + "</div>"
            + root_line
        )

    st.markdown(
        f"<div style='background:#181B20;border:1px solid #2A2F3A;"
        f"border-left:3px solid {sev_accent};border-radius:10px;padding:12px 14px;'>"
        "<div style='font-size:13px;font-weight:700;color:#F9FAFB;margin-bottom:4px;'>"
        "Incident Summary &amp; Matching Trace Journey</div>"
        f"<div style='font-size:12px;color:#9CA3AF;margin-bottom:10px;'>{summary_txt}</div>"
        f"{body_html}</div>",
        unsafe_allow_html=True,
    )


def _render_ops_tab(
    runs_df: pd.DataFrame, ops: dict[str, Any], heavy: dict[str, Any], tz_name: str, tz_label: str
) -> None:
    if runs_df.empty:
        st.info("No Dagster pipeline runs recorded yet.")
    else:
        st.caption(f"Average run duration: {ops['avg_duration_sec']:.2f} s")
        formatted = pd.DataFrame(
            {
                f"Run Time ({tz_label})": _convert_series(runs_df["started_at"], tz_name).dt.strftime(
                    f"%b %d %H:%M {tz_label}"
                ),
                "Duration": [f"{d:.1f}s" for d in runs_df["duration_sec"]],
                "Rows Ingested": [f"{int(r):,}" for r in runs_df["rows_processed"]],
                "Rejected %": [f"{p:.2f}%" for p in runs_df["rejected_pct"]],
                "dbt Tests": [
                    f"{int(p)} / {int(t)}" if int(t or 0) > 0 else ("PASS" if ok else "FAIL")
                    for ok, p, t in zip(
                        runs_df["dbt_tests_passed"],
                        runs_df["dbt_tests_passed_count"],
                        runs_df["dbt_tests_total_count"],
                        strict=True,
                    )
                ],
                "Status": runs_df["status"],
            }
        )
        styled = (
            formatted.style.map(
                lambda v: "color:#EF4444;font-weight:700;" if v == "FAIL" else "color:#10B981;font-weight:600;",
                subset=["dbt Tests"],
            ).map(
                lambda v: "color:#10B981;font-weight:700;" if v == "SUCCESS" else "color:#EF4444;font-weight:700;",
                subset=["Status"],
            )
        )
        st.dataframe(styled, use_container_width=True, hide_index=True)

    dlq_reasons, dlq_recent = heavy["dlq_reasons"], heavy["dlq_recent"]
    if not dlq_reasons.empty:
        total_dlq = int(heavy.get("dlq_total_rows") or dlq_reasons["cnt"].sum())
        top_reason = str(dlq_reasons.iloc[0]["error_reason"]).split(":")[0]
        st.caption(f"Dead-Letter Queue (`rejected_logs`): Quarantined {total_dlq:,} lines · Top reason: {top_reason}")
        with st.expander("View sample quarantined lines (DLQ)"):
            d_disp = dlq_recent.copy()
            d_disp["ingested_at"] = _convert_series(d_disp["ingested_at"], tz_name).dt.strftime(
                f"%b %d %H:%M {tz_label}"
            )
            st.dataframe(d_disp, use_container_width=True, hide_index=True)


def _render_refresh_strip(
    latest_minute: Any, tz_name: str, tz_label: str, is_sim: bool, refresh_sec: int | None
) -> None:
    """Render the inline metadata + JS countdown pill + interval selector + Refresh button."""
    latest_disp = _format_ts(latest_minute, tz_name, "%Y-%m-%d %H:%M")
    c_meta, c_pill, c_sel, c_btn = st.columns([4.2, 4.2, 1.0, 1.2], vertical_alignment="center")

    with c_meta:
        st.caption(f"Latest completed minute ({tz_label}): {latest_disp} {tz_label} · Read-only DuckDB")

    with c_pill:
        paused = is_sim or refresh_sec is None
        if paused:
            dot_css = "background:#6B7280;"
            text_html = (
                "<span style='color:#9CA3AF;font-weight:600;'>Auto-refresh paused</span>"
                " <span style='color:#4B5563;margin:0 4px;'>|</span> "
                "<span style='color:#9CA3AF;'>Manual mode</span>"
            )
            bar_pct = 0
            total_sec = 0
            next_str = ""
        else:
            from zoneinfo import ZoneInfo

            next_dt = datetime.now(ZoneInfo(tz_name)) + timedelta(seconds=refresh_sec)
            next_str = next_dt.strftime(f"%b %d, %H:%M:%S {tz_label}")
            mins, secs = divmod(refresh_sec, 60)
            dot_css = "background:#3B82F6;animation:lp-pulse 1.5s infinite;"
            text_html = (
                f"<span style='color:#E5E7EB;font-weight:600;'>Refreshing in "
                f"<span id='lp-cd'>{mins:02d}:{secs:02d}</span></span>"
                " <span style='color:#4B5563;margin:0 4px;'>|</span> "
                f"<span style='color:#9CA3AF;'>Next: {next_str}</span>"
            )
            bar_pct = 100
            total_sec = refresh_sec

        html_doc = f"""
        <!DOCTYPE html><html><head><style>
        html,body{{margin:0;padding:0;background:transparent;font-family:system-ui,-apple-system,sans-serif;}}
        @keyframes lp-pulse{{0%,100%{{opacity:1;}}50%{{opacity:0.35;}}}}
        .card{{
            background:#181B20;border:1px solid #2A2F3A;border-radius:8px;
            padding:6px 12px 8px 12px;position:relative;overflow:hidden;
            display:flex;align-items:center;gap:8px;font-size:12px;line-height:1.2;
        }}
        .dot{{width:8px;height:8px;border-radius:50%;flex-shrink:0;{dot_css}}}
        .bar{{
            position:absolute;left:0;bottom:0;height:2px;background:#3B82F6;
            width:{bar_pct}%;transition:width 0.9s linear;
        }}
        </style></head><body>
        <div class='card'>
            <span class='dot'></span>
            <div>{text_html}</div>
            <div id='lp-bar' class='bar'></div>
        </div>
        <script>
        (function(){{
            var total = {total_sec};
            if (!total) return;
            var rem = total;
            var cd = document.getElementById('lp-cd');
            var bar = document.getElementById('lp-bar');
            setInterval(function(){{
                rem = Math.max(0, rem - 1);
                var m = String(Math.floor(rem / 60)).padStart(2, '0');
                var s = String(rem % 60).padStart(2, '0');
                if (cd) cd.textContent = m + ':' + s;
                if (bar) bar.style.width = ((rem / total) * 100) + '%';
            }}, 1000);
        }})();
        </script></body></html>
        """
        components.html(html_doc, height=42)

    with c_sel:
        selected = st.selectbox(
            "Refresh Interval",
            list(REFRESH_INTERVALS.keys()),
            key="refresh_interval",
            label_visibility="collapsed",
        )
        if st.session_state.get("_active_refresh_interval") != selected:
            st.session_state["_active_refresh_interval"] = selected
            st.rerun(scope="app")

    with c_btn:
        if st.button("↻ Refresh", use_container_width=True):
            _cached_heavy_ops_stats.clear()
            _cached_incident_traces.clear()
            _cached_services_health.clear()
            st.rerun(scope="app")


def _render_dashboard(
    db_path: Path, window_minutes: int, scenario: str, tz_choice: str, refresh_sec: int | None
) -> None:
    tz_name, tz_label = _tz_info(tz_choice)
    is_sim = scenario != "Live (DuckDB)"
    if is_sim:
        snap, heavy = _build_simulation_snapshot(scenario, window_minutes)
    else:
        snap = fetch_dashboard_snapshot(db_path, window_minutes=window_minutes)
        if snap.get("locked"):
            cached = st.session_state.get("last_snapshot")
            if cached and cached.get("has_data"):
                st.info("⏳ Pipeline is currently writing to DuckDB — showing last completed snapshot.")
                snap = cached
            else:
                st.info("⏳ Pipeline is currently writing to DuckDB — retrying automatically in 2m...")
                return
        elif snap["has_data"]:
            st.session_state["last_snapshot"] = snap

        if not snap["has_data"]:
            st.warning(
                f"No Gold metrics found in `{db_path}` yet. "
                "Run ingestion + `dbt build` (or `dagster dev -m orchestration.pipeline_schedule`) first."
            )
            return
        heavy = _cached_heavy_ops_stats(str(db_path))

    kpis, ts_df, inc_df = snap["kpis"], snap["timeseries"], snap["incidents"]
    chain, ops = snap["service_chain"], snap["ops"]

    _render_status_banner(inc_df, ops, is_sim=is_sim)
    _render_refresh_strip(kpis["latest_minute"], tz_name, tz_label, is_sim=is_sim, refresh_sec=refresh_sec)

    left_col, right_col = st.columns([2, 1], gap="large")

    with left_col:
        st.subheader("App Observability")
        err_delta_pct = kpis["error_rate_delta"] * 100.0
        err_delta_col = "#EF4444" if err_delta_pct > 0.05 else ("#10B981" if err_delta_pct < -0.05 else "#9CA3AF")
        err_border = "#EF4444" if kpis["error_rate_1m"] >= 0.05 else "#2A2F3A"

        p95_delta = kpis["p95_delta_ms"]
        p95_delta_col = "#EF4444" if p95_delta > 50 else ("#10B981" if p95_delta < -20 else "#9CA3AF")
        p95_border = "#F59E0B" if kpis["p95_latency_ms"] >= 500 else "#2A2F3A"

        open_cnt = kpis["open_incidents"]
        inc_border = "#EF4444" if open_cnt > 0 else "#2A2F3A"
        inc_sub_col = "#EF4444" if open_cnt > 0 else "#10B981"

        def _kpi_card(label: str, value: str, sub: str, sub_color: str, left_accent: str = "#2A2F3A") -> str:
            border_left = f"3px solid {left_accent}" if left_accent != "#2A2F3A" else "1px solid #2A2F3A"
            return (
                f"<div style='background:#181B20;border:1px solid #2A2F3A;"
                f"border-left:{border_left};border-radius:10px;padding:12px 14px;'>"
                f"<div style='font-size:11px;color:#9CA3AF;'>{label}</div>"
                f"<div style='font-size:24px;font-weight:700;color:#F9FAFB;margin:4px 0;'>{value}</div>"
                f"<div style='font-size:11px;font-weight:600;color:{sub_color};'>{sub}</div>"
                "</div>"
            )

        kpi_grid = (
            "<div style='display:grid;grid-template-columns:repeat(4,minmax(0,1fr));"
            "gap:10px;margin-bottom:10px;'>"
            + _kpi_card(
                "Events / Sec",
                f"{kpis['events_per_sec']:.2f}",
                f"{kpis['latest_reqs']:,} reqs / min",
                "#9CA3AF",
            )
            + _kpi_card(
                "Error Rate (1m)",
                f"{kpis['error_rate_1m'] * 100:.2f}%",
                f"{err_delta_pct:+.2f}% vs 30m avg",
                err_delta_col,
                err_border,
            )
            + _kpi_card(
                "p95 Latency (ms)",
                f"{kpis['p95_latency_ms']:.0f} ms",
                f"{p95_delta:+.0f} ms vs 30m avg",
                p95_delta_col,
                p95_border,
            )
            + _kpi_card(
                "Open Incidents",
                str(open_cnt),
                f"{open_cnt} active · {kpis['closed_incidents']} resolved",
                inc_sub_col,
                inc_border,
            )
            + "</div>"
        )
        st.markdown(kpi_grid, unsafe_allow_html=True)

        _render_heartbeat_bar(ts_df, window_minutes, tz_name, tz_label)

        metric_choice = st.radio(
            "Chart Signal", ["Error Rate (%)", "p95 Latency (ms)"], horizontal=True, label_visibility="collapsed"
        )

        if not ts_df.empty:
            plot_df = ts_df.copy()
            local_ts = _convert_series(plot_df["minute_ts"], tz_name)
            plot_df["plot_ts"] = local_ts.dt.tz_localize(None)
            plot_df["time_disp"] = local_ts.dt.strftime(f"%b %d, %H:%M {tz_label}")
            if metric_choice == "Error Rate (%)":
                plot_df["value"] = plot_df["error_rate"] * 100.0
                plot_df["threshold"] = plot_df["error_threshold"] * 100.0
                y_title = "Error Rate (%)"
            else:
                plot_df["value"] = plot_df["p95_latency_ms"]
                plot_df["threshold"] = plot_df["p95_threshold"]
                y_title = "p95 Latency (ms)"

            x_enc = alt.X("plot_ts:T", title=f"Time ({tz_label})", axis=alt.Axis(format="%H:%M", tickCount=6))
            lines = (
                alt.Chart(plot_df)
                .mark_line(strokeWidth=2)
                .encode(
                    x=x_enc,
                    y=alt.Y("value:Q", title=y_title),
                    color=alt.Color("service:N", title="Service", scale=SERVICE_COLORS),
                    tooltip=[
                        alt.Tooltip("time_disp:N", title=f"Time ({tz_label})"),
                        alt.Tooltip("service:N", title="Service"),
                        alt.Tooltip("value:Q", title=y_title, format=".2f"),
                        alt.Tooltip("request_count:Q", title="Requests"),
                    ],
                )
            )
            thresh = (
                alt.Chart(plot_df)
                .mark_line(strokeDash=[5, 4], strokeWidth=1.5, opacity=0.7)
                .encode(x=x_enc, y=alt.Y("max(threshold):Q", title=y_title), color=alt.value("#EF4444"))
            )

            chart_layers: list[alt.Chart] = []
            if not inc_df.empty:
                min_utc = pd.to_datetime(ts_df["minute_ts"], utc=True).min()
                max_utc = pd.to_datetime(ts_df["minute_ts"], utc=True).max()
                band_rows: list[dict[str, Any]] = []
                for _, ir in inc_df.iterrows():
                    s_utc = pd.to_datetime(ir["start_ts"], utc=True)
                    e_utc = pd.to_datetime(ir["end_ts"], utc=True)
                    if e_utc < min_utc or s_utc > max_utc:
                        continue
                    b_start = max(s_utc, min_utc)
                    b_end = min(e_utc, max_utc)
                    if b_start == b_end:
                        b_end = b_end + pd.Timedelta(minutes=1)
                    b_start_loc = b_start.tz_convert(tz_name)
                    b_end_loc = b_end.tz_convert(tz_name)
                    kind = str(ir["anomaly_kind"])
                    band_rows.append(
                        {
                            "band_start": b_start_loc.tz_localize(None),
                            "band_end": b_end_loc.tz_localize(None),
                            "band_color": "#F59E0B" if kind == "latency_spike" else "#EF4444",
                            "Severity": str(ir["severity"]),
                            "Root Cause": str(ir["root_service"]),
                            "Issue Type": ISSUE_LABELS.get(kind, kind),
                            "Status": str(ir["status"]),
                            "Start": b_start_loc.strftime(f"%b %d, %H:%M {tz_label}"),
                            "End": b_end_loc.strftime(f"%b %d, %H:%M {tz_label}"),
                        }
                    )
                if band_rows:
                    bands_df = pd.DataFrame(band_rows)
                    for hex_col in bands_df["band_color"].unique():
                        sub_bands = bands_df[bands_df["band_color"] == hex_col]
                        chart_layers.append(
                            alt.Chart(sub_bands)
                            .mark_rect(opacity=0.14, color=hex_col)
                            .encode(
                                x=alt.X("band_start:T"),
                                x2=alt.X2("band_end:T"),
                                tooltip=[
                                    alt.Tooltip("Severity:N"),
                                    alt.Tooltip("Root Cause:N"),
                                    alt.Tooltip("Issue Type:N"),
                                    alt.Tooltip("Status:N"),
                                    alt.Tooltip("Start:N"),
                                    alt.Tooltip("End:N"),
                                ],
                            )
                        )

            chart_layers.extend([lines, thresh])
            st.altair_chart(
                alt.layer(*chart_layers).properties(
                    height=220, title=f"Last {window_minutes}m — {metric_choice} (dashed = 3σ threshold)"
                ),
                use_container_width=True,
            )

        tab_inc, tab_err, tab_ops, tab_chaos = st.tabs(
            ["Incidents", f"Top Errors ({window_minutes}m)", "Pipeline Runs (Ops)", "Chaos Lab (GameDay)"]
        )

        with tab_inc:
            _render_incidents_tab(inc_df, db_path, is_sim, scenario, tz_name, tz_label)

        with tab_err:
            err_df = snap["top_errors"]
            if err_df.empty:
                st.info(f"No errors recorded in the last {window_minutes} minutes.")
            else:
                bar = (
                    alt.Chart(err_df)
                    .mark_bar(cornerRadiusEnd=3)
                    .encode(
                        x=alt.X("error_count:Q", title="Occurrences"),
                        y=alt.Y("template:N", sort="-x", title="Error Pattern"),
                        color=alt.Color("service:N", title="Service", scale=SERVICE_COLORS),
                        tooltip=[
                            alt.Tooltip("service:N", title="Service"),
                            alt.Tooltip("template:N", title="Error Pattern"),
                            alt.Tooltip("error_count:Q", title="Occurrences"),
                        ],
                    )
                    .properties(height=220)
                    .configure_view(strokeWidth=0)
                )
                st.altair_chart(bar, use_container_width=True)

        with tab_ops:
            _render_ops_tab(snap["pipeline_runs"], ops, heavy, tz_name, tz_label)

        with tab_chaos:
            st.caption(
                "Resilience & Detection Testing Lab — inject controlled failures into `payments` "
                "to validate 3σ anomaly detection, `trace_id` root-cause attribution, and alerting SLA."
            )
            health = _cached_services_health()
            chaos_cards: list[str] = []
            for h in health:
                if not h["online"]:
                    c_accent, c_pill, c_sub = "#4B5563", _pill("OFFLINE", "muted"), "Run .\\scripts\\run_local.ps1"
                elif h["error_rate"] > 0.05 or h["extra_latency_ms"] > 0:
                    c_accent = "#EF4444"
                    c_pill = _pill("CHAOS ACTIVE", "red")
                    c_sub = f"err={h['error_rate'] * 100:.0f}% · +lat={h['extra_latency_ms']} ms"
                else:
                    c_accent = "#10B981"
                    c_pill = _pill("ONLINE", "green")
                    c_sub = f"err={h['error_rate'] * 100:.0f}% · +lat={h['extra_latency_ms']} ms"
                chaos_cards.append(
                    f"<div style='background:#181B20;border:1px solid #2A2F3A;"
                    f"border-left:3px solid {c_accent};border-radius:10px;padding:10px 12px;'>"
                    "<div style='display:flex;justify-content:space-between;align-items:center;'>"
                    f"<span style='font-size:13px;font-weight:700;color:#F9FAFB;'>"
                    f"{h['service']} <span style='color:#9CA3AF;font-weight:400;'>(:{h['port']})</span></span>"
                    f"{c_pill}</div>"
                    f"<div style='font-size:12px;color:#9CA3AF;margin-top:6px;'>{c_sub}</div>"
                    "</div>"
                )
            st.markdown(
                "<div style='display:grid;grid-template-columns:repeat(3,minmax(0,1fr));"
                "gap:10px;margin-bottom:10px;'>"
                + "".join(chaos_cards)
                + "</div>",
                unsafe_allow_html=True,
            )

            b1, b2, b3 = st.columns(3)
            with b1:
                if st.button("Hard Failure 40%", use_container_width=True):
                    ok, msg = trigger_chaos(error_rate=0.4, extra_latency_ms=0)
                    _cached_services_health.clear()
                    (st.success if ok else st.error)(msg)
                st.caption("Expected: SEV-1 on `payments`, 502s on `orders`/`gateway` within ~2–3m.")
            with b2:
                if st.button("Grey Failure +2000ms", use_container_width=True):
                    ok, msg = trigger_chaos(error_rate=None, extra_latency_ms=2000)
                    _cached_services_health.clear()
                    (st.success if ok else st.error)(msg)
                st.caption("Expected: p95 latency spike anomaly while error rate stays ~1%.")
            with b3:
                if st.button("Restore Baseline", use_container_width=True):
                    ok, msg = trigger_chaos(error_rate=None, extra_latency_ms=0)
                    _cached_services_health.clear()
                    (st.success if ok else st.error)(msg)
                st.caption("Expected: services return to ~1% baseline; open incidents auto-close after 5m.")

    with right_col:
        st.subheader("Service Health Chain")
        for idx, node in enumerate(chain):
            if node["state"] == "Failing (Root)":
                tone, accent, pill_lbl = "red", "#EF4444", "FAILING (ROOT)"
            elif node["state"] == "Degraded":
                tone, accent, pill_lbl = "amber", "#F59E0B", "DEGRADED"
            else:
                tone, accent, pill_lbl = "green", "#10B981", "HEALTHY"
            role = SERVICE_ROLES.get(node["service"], "Service")
            card_html = (
                f"<div style='background:#181B20;border:1px solid #2A2F3A;"
                f"border-left:3px solid {accent};border-radius:10px;padding:10px 12px;'>"
                "<div style='display:flex;justify-content:space-between;align-items:center;'>"
                f"<div style='font-size:14px;color:#F9FAFB;'><strong>{node['service']}</strong> "
                f"<span style='color:#9CA3AF;font-size:12px;'>({role})</span></div>"
                f"{_pill(pill_lbl, tone)}</div>"
                f"<div style='font-size:12px;color:#9CA3AF;margin:4px 0 8px 0;'>"
                f"{_service_diagnosis(node)}</div>"
                "<div style='display:grid;grid-template-columns:repeat(3,1fr);gap:8px;"
                "border-top:1px solid #2A2F3A;padding-top:8px;'>"
                "<div><div style='font-size:11px;color:#9CA3AF;'>Error Rate</div>"
                f"<div style='font-size:16px;font-weight:700;color:#F9FAFB;'>"
                f"{node['error_rate'] * 100:.1f}%</div></div>"
                "<div><div style='font-size:11px;color:#9CA3AF;'>p95 Speed</div>"
                f"<div style='font-size:16px;font-weight:700;color:#F9FAFB;'>"
                f"{node['p95_latency_ms']:.0f} ms</div></div>"
                "<div><div style='font-size:11px;color:#9CA3AF;'>Traffic/1m</div>"
                f"<div style='font-size:16px;font-weight:700;color:#F9FAFB;'>"
                f"{node['request_count']}</div></div>"
                "</div></div>"
            )
            st.markdown(card_html, unsafe_allow_html=True)
            if idx < len(chain) - 1:
                st.markdown(
                    "<div style='text-align:center;color:#6B7280;margin:2px 0;font-size:12px;'>↓</div>",
                    unsafe_allow_html=True,
                )

        age_sec = ops["last_ingest_age_sec"]
        if ops["status"] not in ("SUCCESS", "NO_RUNS"):
            ops_pill = _pill(f"FAILED ({ops['status']})", "red")
            ops_accent, age_color = "#EF4444", "#EF4444"
        elif age_sec is not None and age_sec <= 120:
            ops_pill = _pill(f"LIVE · {_format_age(age_sec)}", "green")
            ops_accent, age_color = "#10B981", "#10B981"
        else:
            ops_pill = _pill(f"IDLE · {_format_age(age_sec)}", "amber")
            ops_accent, age_color = "#F59E0B", "#F59E0B"
        st.markdown(
            "<div style='display:flex;justify-content:space-between;align-items:center;"
            "margin:12px 0 6px 0;'>"
            "<span style='font-size:1.15rem;font-weight:600;color:#F9FAFB;'>Data Pipeline Health</span>"
            f"{ops_pill}</div>",
            unsafe_allow_html=True,
        )

        if ops["dbt_tests_total_count"] > 0:
            dbt_str = f"{ops['dbt_tests_passed_count']} / {ops['dbt_tests_total_count']} Passed"
            all_pass = ops["dbt_tests_passed_count"] == ops["dbt_tests_total_count"]
            dbt_color = "#10B981" if all_pass else "#EF4444"
        elif ops["dbt_tests_passed"] is True:
            dbt_str, dbt_color = "PASS", "#10B981"
        elif ops["dbt_tests_passed"] is False:
            dbt_str, dbt_color = "FAIL", "#EF4444"
        else:
            dbt_str, dbt_color = "N/A", "#9CA3AF"

        tile_style = (
            "background:#111318;border:1px solid #232730;border-radius:8px;padding:8px 10px;"
        )
        ops_card_html = (
            f"<div style='background:#181B20;border:1px solid #2A2F3A;"
            f"border-left:3px solid {ops_accent};border-radius:10px;padding:12px 14px;'>"
            "<div style='display:grid;grid-template-columns:repeat(2,1fr);gap:8px;'>"
            f"<div style='{tile_style}'>"
            "<div style='font-size:11px;color:#9CA3AF;'>Last Run Age</div>"
            f"<div style='font-size:16px;font-weight:700;color:{age_color};'>{_format_age(age_sec)}</div>"
            "</div>"
            f"<div style='{tile_style}'>"
            "<div style='font-size:11px;color:#9CA3AF;'>dbt Quality Tests</div>"
            f"<div style='font-size:16px;font-weight:700;color:{dbt_color};'>{dbt_str}</div>"
            "</div>"
            f"<div style='{tile_style}'>"
            "<div style='font-size:11px;color:#9CA3AF;'>Rows Logged (Ops)</div>"
            f"<div style='font-size:16px;font-weight:700;color:#F9FAFB;'>{ops['rows_processed_total']:,}</div>"
            "</div>"
            f"<div style='{tile_style}'>"
            "<div style='font-size:11px;color:#9CA3AF;'>Rejected Lines (DLQ)</div>"
            f"<div style='font-size:16px;font-weight:700;color:#F9FAFB;'>{ops['rejected_pct']:.2f}%</div>"
            "</div></div>"
            "<div style='border-top:1px solid #232730;margin-top:10px;padding-top:8px;"
            "font-size:11px;color:#9CA3AF;line-height:1.6;'>"
            f"<div>Bronze: {heavy['bronze_rows']:,} · Silver: {heavy['silver_rows']:,} · "
            f"Gold Incidents: {ops['gold_incidents_total']}</div>"
            f"<div>Alerts Sent: {ops['alerts_sent']} · Channel: {ops['last_alert_channel']}</div>"
            "</div></div>"
        )
        st.markdown(ops_card_html, unsafe_allow_html=True)


def main() -> None:
    head_left, head_right = st.columns([2, 3], vertical_alignment="center")
    with head_left:
        st.title("LogPulse — Live Observability")
    with head_right:
        scenario = st.segmented_control("View Mode", SCENARIOS, default="Live (DuckDB)", label_visibility="collapsed")
        scenario = scenario or "Live (DuckDB)"

    st.session_state.setdefault("refresh_interval", "1m")
    st.session_state.setdefault("_active_refresh_interval", st.session_state["refresh_interval"])
    refresh_sec = REFRESH_INTERVALS[st.session_state["refresh_interval"]]

    with st.sidebar:
        st.header("Controls")
        window_minutes = st.slider("Chart Window (minutes)", min_value=15, max_value=120, value=30, step=15)
        tz_choice = st.radio("Display Timezone", ["IST", "UTC"], index=0, horizontal=True)

    db_path = DEFAULT_DB
    if refresh_sec is not None and scenario == "Live (DuckDB)":

        @st.fragment(run_every=refresh_sec)
        def _live_view() -> None:
            _render_dashboard(db_path, window_minutes, scenario, tz_choice, refresh_sec)

        _live_view()
    else:
        _render_dashboard(db_path, window_minutes, scenario, tz_choice, refresh_sec)


if __name__ == "__main__":
    main()
