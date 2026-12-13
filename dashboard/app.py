"""LogPulse Dual-Lens Live Dashboard (Option C: App Observability + Pipeline Ops).

Usage:
    streamlit run dashboard/app.py
"""
from __future__ import annotations

import os
import sys
from pathlib import Path

import altair as alt
import pandas as pd
import streamlit as st

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from dashboard.queries import fetch_dashboard_snapshot  # noqa: E402

st.set_page_config(
    page_title="LogPulse — Live Observability & Pipeline Ops",
    page_icon="🔥",
    layout="wide",
    initial_sidebar_state="collapsed",
)

DEFAULT_DB = Path(os.getenv("LOGPULSE_DUCKDB_PATH", str(REPO_ROOT / "data" / "logpulse.duckdb")))

SERVICE_ROLES = {
    "gateway": "Front Door",
    "orders": "Order Desk",
    "payments": "Cash Register",
}

SERVICE_COLORS = alt.Scale(
    domain=["payments", "orders", "gateway"],
    range=["#3B82F6", "#F59E0B", "#10B981"],
)


def _format_age(age_sec: float | None) -> str:
    if age_sec is None:
        return "No runs yet"
    secs = int(max(0, age_sec))
    if secs < 60:
        return f"{secs}s ago"
    mins = secs // 60
    if mins < 60:
        return f"{mins}m ago"
    hours = mins // 60
    if hours < 24:
        rem_m = mins % 60
        return f"{hours}h {rem_m}m ago" if rem_m else f"{hours}h ago"
    days = hours // 24
    rem_h = hours % 24
    return f"{days}d {rem_h}h ago" if rem_h else f"{days}d ago"


def _style_severity(val: str) -> str:
    if val == "SEV-1":
        return "color: #EF4444; font-weight: 700;"
    if val == "SEV-2":
        return "color: #F59E0B; font-weight: 700;"
    return "color: #3B82F6; font-weight: 600;"


def _style_status(val: str) -> str:
    if val == "OPEN":
        return "color: #EF4444; font-weight: 700;"
    if val == "CLOSED":
        return "color: #10B981; font-weight: 600;"
    return ""


def _render_dashboard(db_path: Path, window_minutes: int) -> None:
    snap = fetch_dashboard_snapshot(db_path, window_minutes=window_minutes)
    if snap.get("locked"):
        cached = st.session_state.get("last_snapshot")
        if cached and cached.get("has_data"):
            st.info("⏳ Pipeline is currently writing to DuckDB — showing last completed snapshot.")
            snap = cached
        else:
            st.info("⏳ Pipeline is currently writing to DuckDB — retrying automatically in 10s...")
            return
    elif snap["has_data"]:
        st.session_state["last_snapshot"] = snap

    if not snap["has_data"]:
        st.warning(
            f"No Gold metrics found in `{db_path}` yet. "
            "Run ingestion + `dbt build` (or `dagster dev -m orchestration.pipeline_schedule`) first."
        )
        return

    kpis = snap["kpis"]
    ts_df: pd.DataFrame = snap["timeseries"]
    inc_df: pd.DataFrame = snap["incidents"]
    chain: list[dict] = snap["service_chain"]
    ops: dict = snap["ops"]

    st.caption(f"Latest completed minute (UTC): {kpis['latest_minute']} · Read-only DuckDB")

    left_col, right_col = st.columns([2, 1], gap="large")

    # --- LEFT PANE (2/3): App Observability ---
    with left_col:
        st.subheader("App Observability")
        c1, c2, c3, c4 = st.columns(4)
        with c1, st.container(border=True):
            st.metric("Events / Sec", f"{kpis['events_per_sec']:.2f}")
        with c2, st.container(border=True):
            st.metric(
                "Error Rate (1m)",
                f"{kpis['error_rate_1m'] * 100:.2f}%",
                delta=f"{kpis['error_rate_delta'] * 100:+.2f}%",
                delta_color="inverse",
            )
        with c3, st.container(border=True):
            st.metric(
                "p95 Latency (ms)",
                f"{kpis['p95_latency_ms']:.0f} ms",
                delta=f"{kpis['p95_delta_ms']:+.0f} ms",
                delta_color="inverse",
            )
        with c4, st.container(border=True):
            st.metric("Open Incidents", str(kpis["open_incidents"]))

        metric_choice = st.radio(
            "Chart Signal",
            ["Error Rate (%)", "p95 Latency (ms)"],
            horizontal=True,
            label_visibility="collapsed",
        )

        if not ts_df.empty:
            plot_df = ts_df.copy()
            if metric_choice == "Error Rate (%)":
                plot_df["value"] = plot_df["error_rate"] * 100.0
                plot_df["threshold"] = plot_df["error_threshold"] * 100.0
                y_title = "Error Rate (%)"
            else:
                plot_df["value"] = plot_df["p95_latency_ms"]
                plot_df["threshold"] = plot_df["p95_threshold"]
                y_title = "p95 Latency (ms)"

            lines = (
                alt.Chart(plot_df)
                .mark_line(point=False, strokeWidth=2)
                .encode(
                    x=alt.X("utcyearmonthdatehoursminutes(minute_ts):T", title="Time (UTC)"),
                    y=alt.Y("value:Q", title=y_title),
                    color=alt.Color("service:N", title="Service", scale=SERVICE_COLORS),
                    tooltip=[
                        alt.Tooltip("minute_ts:T", title="Time (UTC)"),
                        alt.Tooltip("service:N", title="Service"),
                        alt.Tooltip("value:Q", title=y_title, format=".2f"),
                        alt.Tooltip("request_count:Q", title="Requests"),
                    ],
                )
            )
            thresh = (
                alt.Chart(plot_df)
                .mark_line(strokeDash=[5, 4], strokeWidth=1.5, opacity=0.7)
                .encode(
                    x=alt.X("utcyearmonthdatehoursminutes(minute_ts):T", title="Time (UTC)"),
                    y=alt.Y("max(threshold):Q", title=y_title),
                    color=alt.value("#EF4444"),
                )
            )
            chart_title = f"Last {window_minutes}m — {metric_choice} (dashed = 3σ threshold)"
            st.altair_chart(
                (lines + thresh).properties(height=300, title=chart_title),
                use_container_width=True,
            )

        st.markdown("#### Active & Recent Incidents")
        if inc_df.empty:
            st.info("No incidents detected in the current database.")
        else:
            display_inc = inc_df.copy()
            display_inc["incident_id"] = display_inc["incident_id"].str.slice(0, 8)
            display_inc["start_ts"] = pd.to_datetime(display_inc["start_ts"], utc=True).dt.strftime(
                "%Y-%m-%d %H:%M UTC"
            )
            cols_to_show = [
                "incident_id",
                "severity",
                "status",
                "root_service",
                "affected_services",
                "top_fingerprint",
                "start_ts",
            ]
            styled_inc = (
                display_inc[cols_to_show]
                .style.map(_style_severity, subset=["severity"])
                .map(_style_status, subset=["status"])
            )
            st.dataframe(styled_inc, use_container_width=True, hide_index=True)

    # --- RIGHT PANE (1/3): Service Chain & Pipeline Ops ---
    with right_col:
        st.subheader("Service Health Chain")
        for idx, node in enumerate(chain):
            badge = (
                "🔴 Failing (Root)"
                if node["state"] == "Failing (Root)"
                else ("🟡 Degraded" if node["state"] == "Degraded" else "🟢 Healthy")
            )
            role_label = SERVICE_ROLES.get(node["service"], "Service")
            with st.container(border=True):
                st.markdown(f"**{node['service']}** ({role_label}) — {badge}")
                st.caption(
                    f"Total Err: {node['error_rate'] * 100:.1f}% | "
                    f"Own 500: {node['own_error_rate'] * 100:.1f}% | "
                    f"p95: {node['p95_latency_ms']:.0f} ms | "
                    f"Reqs/1m: {node['request_count']}"
                )
            if idx < len(chain) - 1:
                st.markdown("<div style='text-align:center;color:#888;'>↓</div>", unsafe_allow_html=True)

        ops_badge = "🟢 Dagster OK" if ops["status"] == "SUCCESS" else f"🟡 {ops['status']}"
        st.subheader(f"Data Pipeline Health · {ops_badge}")
        with st.container(border=True):
            age_str = _format_age(ops["last_ingest_age_sec"])
            dbt_str = (
                "PASS"
                if ops["dbt_tests_passed"]
                else ("FAIL" if ops["dbt_tests_passed"] is False else "N/A")
            )
            o1, o2 = st.columns(2)
            o1.metric("Last Run Age", age_str)
            o2.metric("dbt Tests", dbt_str)
            o3, o4 = st.columns(2)
            o3.metric("Rows Logged (Ops)", f"{ops['rows_processed_total']:,}")
            o4.metric("Rejected Lines %", f"{ops['rejected_pct']:.2f}%")
            st.caption(
                f"Discord Alerts Sent: {ops['alerts_sent']} (channel: {ops['last_alert_channel']})"
            )

        st.caption("Pipeline: Bronze Parquet → Silver stg_logs → Gold incidents → Discord")


def main() -> None:
    st.title("LogPulse — Live Observability & Pipeline Ops")
    with st.sidebar:
        st.header("Controls")
        db_input = st.text_input("DuckDB Path", value=str(DEFAULT_DB))
        window_minutes = st.slider("Chart Window (minutes)", min_value=15, max_value=120, value=30, step=15)
        auto_refresh = st.checkbox("Auto-refresh every 10s", value=True)

    db_path = Path(db_input)
    if auto_refresh:

        @st.fragment(run_every="10s")
        def _live_view() -> None:
            _render_dashboard(db_path, window_minutes)

        _live_view()
    else:
        _render_dashboard(db_path, window_minutes)


if __name__ == "__main__":
    main()
