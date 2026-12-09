# LogPulse

A smoke detector for software. Demo services write logs, a pipeline turns them into
clean metrics, detects abnormal error rates, groups them into incidents, and shows
everything on a live dashboard.

**Current status — Week 2 complete:** Demo services, live/historical load generators,
incremental Bronze Parquet ingestion, DuckDB + dbt Silver/Gold models (incremental
1-minute metrics, two-pass 3σ anomaly detection, correlated root-cause incidents),
Dagster 1-minute orchestration with `ops.pipeline_runs`, and 20 `pytest` + 34 dbt tests.
Next up: Week 3 (Streamlit live dashboard, Discord webhook alerts, and GitHub Actions CI).

## Folder layout
```
logpulse/
  services/        demo FastAPI app (run as gateway, orders, payments)
  loadgen/         loadgen.py (live traffic) and backfill.py (historical logs)
  scripts/         PowerShell helpers: run_local, stop_local, chaos
  tests/           pytest smoke, Bronze ingestion, Gold dbt & Dagster tests (20 passing)
  ingestion/       byte-offset reader, JSON parser, partitioned Parquet writer, DuckDB explorer
  dbt_project/     Silver (stg_logs, error_fingerprints) & Gold (service_metrics_1m, anomalies, incidents)
  orchestration/   Dagster 1-minute schedule + ops.pipeline_runs logger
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
python loadgen\loadgen.py               # starts traffic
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
python loadgen\backfill.py --days 2 --rpm 120 --incidents 3 --out logs\backfill
python -m ingestion.ingest --log-dir logs\backfill --out-dir data\bronze --state-file data\state\backfill_offsets.json
python -m ingestion.explore_bronze --bronze-dir data\bronze
```
For live logs from `run_local.ps1` (runs once, or add `--interval 10` for micro-batch loop):
```powershell
python -m ingestion.ingest --log-dir logs --out-dir data\bronze --state-file data\state\offsets.json
```

### Measured Week 1 Benchmark (Local Windows i5, 8 GB RAM)
- **Backfill ingestion:** `611,832` lines across 3 services ingested in `31.32 s` (`19,537 lines/s`)
- **Bronze output:** `608,775` valid rows across `49` UTC `(dt, hr)` partitions (`147` Parquet files)
- **Dead-letter quarantine:** `3,057` malformed lines (`0.50%`) routed to `data/bronze/rejected_logs/`
- **Idempotency check:** Re-running ingestion with no new lines read `0` lines in `0.02 s`
- **DuckDB over Bronze Parquet:** Summary query `252 ms`; per-service error rate & p95 latency breakdown `185 ms`

## Run dbt Silver & Gold Models + Evaluate Ground Truth
```powershell
cd dbt_project
dbt build --profiles-dir . --project-dir .
cd ..
python -m ingestion.eval_truth --duckdb data\logpulse.duckdb --truth logs\backfill\incidents_truth.json
```

## Run Dagster Orchestration (1-Minute Schedule)
```powershell
dagster dev -m orchestration.definitions
```
Runs `bronze_logs` -> `dbt_analytics` -> `pipeline_run_log` sequentially every minute and records each run in DuckDB `ops.pipeline_runs`.

### Measured Week 2 Benchmark (Local Windows i5, 8 GB RAM)
- **dbt build (608,775 Bronze rows):** `5` models + `34` data tests (`39/39` PASS, `0` errors) in `5.37 s`
- **Ground-truth evaluation (`incidents_truth.json`):** `3/3` hidden outages caught — **100.0% precision**, **100.0% recall**, **0.0 min** average detection delay, `0` false positives across 2 days
- **Dagster end-to-end job (`logpulse_pipeline_job`):** `bronze_logs` -> `dbt_analytics` -> `ops.pipeline_runs` completed in `31.36 s`

## Tests
```powershell
pytest -v
```
Currently **20 tests** passing (service smoke tests, Bronze parser/offsets/idempotency, synthetic Gold dbt incident state-machine & correlation tests, and Dagster orchestration tests).


## Next steps (Week 3)
1. Build `dashboard/` Streamlit live dashboard (10s auto-refresh, DuckDB `read_only=True`).
2. Add Discord webhook alerting (`alert_log` deduplication) + console fallback.
3. Add GitHub Actions CI (`pytest` + `dbt build` checks), chaos runs, and demo GIF.
