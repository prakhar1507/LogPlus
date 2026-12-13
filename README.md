# LogPulse

[![LogPulse CI](https://github.com/prakhar1507/LogPlus/actions/workflows/ci.yml/badge.svg)](https://github.com/prakhar1507/LogPlus/actions/workflows/ci.yml)

A smoke detector for software. Demo services write logs, a pipeline turns them into
clean metrics, detects abnormal error rates & latency spikes, groups cascading failures
into root-cause incidents, dispatches idempotent Discord alerts, and shows everything
on a live Dual-Lens dashboard.

**Current status — Week 3 complete:** Demo services, live/historical load generators,
incremental Bronze Parquet ingestion, DuckDB + dbt Silver/Gold models, Dagster 1-minute
orchestration (`ops.pipeline_runs`), idempotent Discord webhook alerting (`ops.alert_log`),
Dual-Lens Streamlit live dashboard, GitHub Actions CI (`ruff` + `pytest` + `dbt build`),
and **27 `pytest` + 34 `dbt` tests** passing.

## Architecture

```mermaid
flowchart LR
    LG["live_traffic.py / historical_logs.py"] --> GW["gateway (:8000) -> orders (:8001) -> payments (:8002)"]
    GW --> LOGS["logs/*.log (JSONL + 0.5% malformed)"]
    LOGS --> ING["ingestion/ingest_logs.py\n(byte-offset tracked)"]
    ING -->|valid| RAW["Bronze: raw_logs\n(dt/hr Parquet)"]
    ING -->|malformed| REJ["Bronze: rejected_logs\n(dead-letter Parquet)"]
    RAW --> STG["Silver: stg_logs + error_fingerprints"]
    STG --> M1M["Gold: service_metrics_1m\n(incremental completed mins)"]
    M1M --> ANOM["Gold: anomalies\n(two-pass 30m mean + 3σ)"]
    ANOM --> INC["Gold: incidents\n(3m open / 5m close, root_service)"]
    STG --> INC
    DAG["Dagster 1m Schedule\n(sequential job)"] -.-> ING
    DAG -.-> STG
    DAG --> OPS["ops.pipeline_runs & ops.alert_log"]
    INC --> HOOK["alerting/discord_alerts.py\n(Discord webhook / console)"]
    M1M -->|read_only=True, 10s| UI["dashboard/app.py\n(Dual-Lens Streamlit)"]
    INC -->|read_only=True| UI
    OPS -->|read_only=True| UI
```

## Folder layout
```
logpulse/
  services/        demo FastAPI app (run as gateway, orders, payments)
  simulator/       live_traffic.py (live traffic) and historical_logs.py (historical logs)
  scripts/         PowerShell helpers (run_local, stop_local, chaos) & check_accuracy.py
  tests/           pytest suite (27 passing: services, ingestion, Gold dbt, Dagster, alerting, dashboard)
  ingestion/       log_validator.py (Pydantic validation) & ingest_logs.py (byte-offset Parquet writer)
  transforms/      Silver (stg_logs, error_fingerprints) & Gold (service_metrics_1m, anomalies, incidents)
  orchestration/   Dagster 1-minute schedule, ops.pipeline_runs logger & alert dispatch
  alerting/        idempotent Discord webhook alerts + ops.alert_log + console fallback
  dashboard/       Dual-Lens Streamlit live dashboard (App Health + Pipeline Ops)
  .github/         GitHub Actions CI (ruff + pytest + synthetic backfill & dbt build)
  dashboard/       (next) Streamlit
  docs/            diagrams, screenshots, demo GIF
  logs/            created at runtime (git-ignored)
  data/            Bronze Parquet & offset checkpoints (git-ignored)
```

## Quick start (Windows, no Docker, lightest on RAM)
Open PowerShell in `D:\logpulse`:
```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt

.\scripts\run_local.ps1                 # starts gateway, orders, payments
$env:BASE_RPS = 100                     # in a second terminal (venv active)
python simulator\live_traffic.py          # starts traffic
```
If PowerShell blocks the activate script, run once:
`Set-ExecutionPolicy -Scope CurrentUser RemoteSigned`

Check that logs are growing:
```powershell
Get-Content logs\payments.log -Wait -Tail 5
```

Stop everything: press Ctrl+C in the load generator, then `.\scripts\stop_local.ps1`.

## Quick start (Docker alternative)
```powershell
docker compose up --build
```
Docker Desktop uses noticeable RAM on an 8 GB machine, so the no-Docker route
above is recommended for day-to-day work.

## Break a service on purpose
```powershell
.\scripts\chaos.ps1 -Service payments -ErrorRate 0.4     # 40% of payments requests fail
.\scripts\chaos.ps1 -Service payments -LatencyMs 2000    # add 2 seconds of latency
.\scripts\chaos.ps1 -Service payments -Reset             # back to normal
```
Expected: ERROR lines in `logs\payments.log`, WARN lines in `logs\orders.log`,
and failure statuses (502) in `logs\gateway.log`.

## Generate history fast & ingest to Bronze Parquet
```powershell
python simulator\historical_logs.py --days 2 --rpm 120 --incidents 3 --out logs\backfill
python -m ingestion.ingest_logs --log-dir logs\backfill --out-dir data\bronze --state-file data\state\backfill_offsets.json
```
For live logs from `run_local.ps1` (runs once, or add `--interval 10` for micro-batch loop):
```powershell
python -m ingestion.ingest_logs --log-dir logs --out-dir data\bronze --state-file data\state\offsets.json
```

### Measured Week 1 Benchmark (Local Windows i5, 8 GB RAM)
- **Backfill ingestion:** `611,832` lines across 3 services ingested in `31.32 s` (`19,537 lines/s`)
- **Bronze output:** `608,775` valid rows across `49` UTC `(dt, hr)` partitions (`147` Parquet files)
- **Dead-letter quarantine:** `3,057` malformed lines (`0.50%`) routed to `data/bronze/rejected_logs/`
- **Idempotency check:** Re-running ingestion with no new lines read `0` lines in `0.02 s`
- **DuckDB over Bronze Parquet:** Summary query `252 ms`; per-service error rate & p95 latency breakdown `185 ms`

## Run dbt Silver & Gold Models + Evaluate Ground Truth
```powershell
cd transforms
dbt build --profiles-dir . --project-dir .
cd ..
python scripts\check_accuracy.py --duckdb data\logpulse.duckdb --truth logs\backfill\incidents_truth.json
```

## Run Dagster Orchestration (1-Minute Schedule)
```powershell
dagster dev -m orchestration.pipeline_schedule
```
Runs `bronze_logs` -> `dbt_analytics` -> `pipeline_run_log` (including Discord/console alert dispatch) sequentially every minute and records each run in DuckDB `ops.pipeline_runs` and `ops.alert_log`.

## Run the Dual-Lens Live Dashboard & Discord Alerts
```powershell
# Optional: copy .env.example to .env and set DISCORD_WEBHOOK_URL for live Discord embeds
streamlit run dashboard/app.py
```
- **Left Pane (2/3):** App Observability — 4 KPI cards, 30-min Error Rate / p95 Latency chart with `3σ` threshold, and Active/Recent Incidents.
- **Right Pane (1/3):** Service Health Chain (`gateway -> orders -> payments`) and Data Pipeline Health (`Last Run Age`, `dbt Tests`, `Rows Logged`, `Rejected Lines %`, `Discord Alerts`).

## Live Demo Runbook (End-to-End Local Traffic)
Run these in separate PowerShell terminals inside `D:\logpulse\logpulse` (with `.\.venv\Scripts\Activate.ps1`):

1. **Terminal 1 — Start Demo Services & Live Traffic:**
   ```powershell
   .\scripts\run_local.ps1
   $env:BASE_RPS = 10
   python simulator\live_traffic.py
   ```
2. **Terminal 2 — Start Dagster Autopilot (1-Minute Schedule):**
   ```powershell
   dagster dev -m orchestration.pipeline_schedule
   ```
   *(Wait ~2 minutes for the first completed live minute to be ingested and built.)*
3. **Terminal 3 — Open Live Dual-Lens Dashboard:**
   ```powershell
   streamlit run dashboard/app.py
   ```
   Open `http://localhost:8501` in your browser (auto-refreshes every 10 seconds).
4. **Terminal 4 (Optional) — Inject Live Chaos & Recover:**
   ```powershell
   .\scripts\chaos.ps1 -Service payments -ErrorRate 0.4    # hard failure (watch SEV-1 + alert)
   .\scripts\chaos.ps1 -Service payments -LatencyMs 2000   # grey failure (p95 latency spike)
   .\scripts\chaos.ps1 -Service payments -Reset            # recover (auto-closes after 5 quiet mins)
   ```
5. **Clean Shutdown:** Press `Ctrl+C` in Terminals 1–3, then run `.\scripts\stop_local.ps1`.

## Data Dictionary
| Layer | Dataset / Table | Description |
| :--- | :--- | :--- |
| **Bronze** | `data/bronze/raw_logs/` | Valid JSON log events partitioned by UTC `(dt, hr)` in Snappy Parquet |
| **Bronze** | `data/bronze/rejected_logs/` | Dead-letter quarantine (`raw_line`, `source_file`, `byte_offset`, `error_reason`) |
| **Silver** | `main_silver.stg_logs` | Typed, UTC-normalized, deduplicated (`trace_id, service, ts`) log events |
| **Silver** | `main_silver.error_fingerprints` | `status >= 500` errors with variable IDs stripped into stable templates |
| **Gold** | `main_gold.service_metrics_1m` | Incremental 1-min per-service metrics (`request_count`, `error_rate`, `own_error_count`, `p95_latency_ms`) |
| **Gold** | `main_gold.anomalies` | Two-pass 30-min rolling `mean + 3σ` flags for error bursts & latency spikes |
| **Gold** | `main_gold.incidents` | Correlated `3m open / 5m close` incidents with `root_service`, `severity`, `top_fingerprint` |
| **Ops** | `ops.pipeline_runs` | Per-run orchestration telemetry (`duration_sec`, `rows_processed`, `rejected_pct`, `dbt_tests_passed`) |
| **Ops** | `ops.alert_log` | Idempotent alert ledger (`incident_id`, `event_type`, `channel`, `status`) |

### Measured Benchmarks (Local Windows i5, 8 GB RAM)
- **Backfill ingestion:** `611,832` lines across 3 services ingested in `31.32 s` (`19,537 lines/s`), `0.50%` malformed quarantined
- **dbt build (608,775 Bronze rows):** `5` models + `34` data tests (`39/39` PASS, `0` errors) in `5.37 s`
- **Ground-truth evaluation (`incidents_truth.json`):** `3/3` hidden outages caught — **100.0% precision**, **100.0% recall**, **0.0 min** average detection delay, `0` false positives across 2 days
- **Dagster end-to-end job (`logpulse_pipeline_job`):** `bronze_logs` -> `dbt_analytics` -> `ops.pipeline_runs` completed in `31.36 s`
- **Lint & Tests:** `ruff check .` (0 errors), `pytest -v` (**27 passed**)

## Tests & Lint
```powershell
ruff check .
pytest -v
```

## Production Scale-Up (Stretch Goals)
- Replace `ingestion/` file tailing with **Redpanda / Kafka** behind the same parser/writer boundary.
- Swap local `data/bronze/` Parquet storage for **S3 / MinIO**.
- Swap DuckDB serving layer for **ClickHouse** when scaling to tens of thousands of events/sec.
