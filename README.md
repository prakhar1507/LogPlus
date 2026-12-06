# LogPulse

A smoke detector for software. Demo services write logs, a pipeline turns them into
clean metrics, detects abnormal error rates, groups them into incidents, and shows
everything on a live dashboard.

This starter contains **Week 1, step 1**: the demo services, a traffic generator,
a historical-log generator, and smoke tests. The ingestion job, dbt models,
orchestration, and dashboard come next (folders are ready and empty).

## Folder layout
```
logpulse/
  services/        demo FastAPI app (run as gateway, orders, payments)
  loadgen/         loadgen.py (live traffic) and backfill.py (historical logs)
  scripts/         PowerShell helpers: run_local, stop_local, chaos
  tests/           pytest smoke tests
  ingestion/       (next) read logs -> Parquet
  dbt_project/     (next) silver and gold models
  orchestration/   (next) Dagster
  dashboard/       (next) Streamlit
  docs/            diagrams, screenshots, demo GIF
  logs/            created at runtime (git-ignored)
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

## Generate history fast
```powershell
python loadgen\backfill.py --days 2 --rpm 120 --incidents 3 --out logs\backfill
```
Creates 2 days of logs in seconds (about 600k lines) and saves the hidden
incidents in `logs\backfill\incidents_truth.json`, so you can later check that
your pipeline finds them.

## Tests
```powershell
pytest
```

## Notes
- All data is synthetic. A script plays the role of users; no real payments or orders exist.
- About 0.5% of lines are malformed on purpose, to exercise the parser and the rejected table.
- A small background error rate (1%) keeps the baseline realistic; anomaly detection
  needs normal noise to measure against.
- Keep timestamps in UTC everywhere.
- Live logs use local time for the daily traffic wave; backfill uses UTC. Both are only shape,
  not data you should rely on.

## Next steps
1. Verify the services and the logs (Day 1-2).
2. Build `ingestion/`: offset tracking, parsing, partitioned Parquet, rejected lines (Day 4-5).
3. Add DuckDB queries and parser tests (Day 6-7).
