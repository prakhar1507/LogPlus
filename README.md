# LogPulse

A smoke detector for software. Demo services write logs, a pipeline turns them into
clean metrics, detects abnormal error rates, groups them into incidents, and shows
everything on a live dashboard.

**Current status — Week 1 complete:** Demo services, live/historical load generators,
incremental Bronze Parquet ingestion (byte-offset tracking, dead-letter quarantine,
atomic writes), DuckDB exploration queries, and 17 `pytest` tests. Next up: Week 2
(dbt Silver/Gold models, anomaly & incident detection, and Dagster orchestration).

## Folder layout
```
logpulse/
  services/        demo FastAPI app (run as gateway, orders, payments)
  loadgen/         loadgen.py (live traffic) and backfill.py (historical logs)
  scripts/         PowerShell helpers: run_local, stop_local, chaos
  tests/           pytest smoke & Bronze ingestion tests (17 passing)
  ingestion/       byte-offset reader, JSON parser, partitioned Parquet writer, DuckDB explorer
  dbt_project/     (next) silver and gold models
  orchestration/   (next) Dagster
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

## Tests
```powershell
pytest -v
```
Currently **17 tests** passing (service smoke tests + parser validation, UTC normalization,
dead-letter routing, partial-line safety, truncation/rotation reset, atomic offsets, and
end-to-end Parquet partitioning + idempotency).

## Notes
- All data is synthetic. A script plays the role of users; no real payments or orders exist.
- About 0.5% of lines are malformed on purpose, to exercise the parser and the rejected table.
- A small background error rate (1%) keeps the baseline realistic; anomaly detection
  needs normal noise to measure against.
- Keep timestamps in UTC everywhere.
- Live logs use local time for the daily traffic wave; backfill uses UTC. Both are only shape,
  not data you should rely on.

## Next steps (Week 2)
1. Build `dbt_project/` Silver models (`stg_logs`, `error_fingerprints`) + dbt data quality tests.
2. Build Gold models (`service_metrics_1m` incremental, `anomalies` 30m rolling mean + 3σ for error rate & p95 latency, correlated `incidents`) and evaluate against `incidents_truth.json`.
3. Add `orchestration/` Dagster 1-minute schedule + `pipeline_runs` Ops table.
