"""Synthetic end-to-end dbt tests for Silver & Gold anomaly/incident logic."""
from __future__ import annotations

import json
import os
import subprocess
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from ingestion.ingest_logs import RAW_LOGS_SCHEMA

REPO_ROOT = Path(__file__).resolve().parents[1]
DBT_DIR = REPO_ROOT / "transforms"


def _dbt_exe() -> str:
    candidate = Path(sys.executable).with_name("dbt.exe" if os.name == "nt" else "dbt")
    return str(candidate) if candidate.exists() else "dbt"


def _write_synthetic_bronze(
    out_dir: Path,
    minutes_spec: list[tuple[int, str, int, int, int]],
) -> Path:
    """Write synthetic Bronze Parquet rows from a list of:
    (minute_offset, service, total_requests, error_500_count, latency_ms).
    Also appends 1 extra trailing minute so all test minutes count as completed.
    """
    base = datetime(2026, 12, 1, 10, 0, 0, tzinfo=timezone.utc)
    rows: list[dict] = []
    max_min = max(m[0] for m in minutes_spec) if minutes_spec else 0

    for min_off, service, total, err_500, lat_ms in minutes_spec:
        ts_min = base + timedelta(minutes=min_off)
        for idx in range(total):
            is_err = idx < err_500
            rows.append(
                {
                    "ts": ts_min + timedelta(seconds=idx % 50),
                    "service": service,
                    "level": "ERROR" if is_err else "INFO",
                    "status": 500 if is_err else 200,
                    "latency_ms": lat_ms,
                    "trace_id": f"{service[:3]}-{min_off:03d}-{idx:04d}",
                    "msg": (
                        f"Query failed for order {10000 + idx}: deadlock detected"
                        if is_err
                        else f"{service} request ok for order {10000 + idx}"
                    ),
                    "source_file": f"{service}.log",
                    "byte_offset": idx * 100,
                    "ingested_at": ts_min + timedelta(seconds=55),
                }
            )

    # Trailing open minute so all test minutes above are < latest_open_minute
    trailing_ts = base + timedelta(minutes=max_min + 1)
    for service in ("gateway", "orders", "payments"):
        rows.append(
            {
                "ts": trailing_ts,
                "service": service,
                "level": "INFO",
                "status": 200,
                "latency_ms": 40,
                "trace_id": f"trail-{service}",
                "msg": f"{service} request ok for order 99999",
                "source_file": f"{service}.log",
                "byte_offset": 0,
                "ingested_at": trailing_ts,
            }
        )

    part_dir = out_dir / "raw_logs" / "dt=2026-12-01" / "hr=10"
    part_dir.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.Table.from_pylist(rows, schema=RAW_LOGS_SCHEMA), part_dir / "part-test.parquet")
    return out_dir


def _run_dbt_build(bronze_dir: Path, duckdb_path: Path) -> None:
    env = os.environ.copy()
    env["LOGPULSE_DUCKDB_PATH"] = str(duckdb_path)
    raw_glob = (bronze_dir / "raw_logs" / "**" / "*.parquet").as_posix()
    cmd = [
        _dbt_exe(),
        "build",
        "--profiles-dir",
        str(DBT_DIR),
        "--project-dir",
        str(DBT_DIR),
        "--vars",
        json.dumps({"bronze_raw_glob": raw_glob}),
    ]
    proc = subprocess.run(cmd, cwd=str(DBT_DIR), env=env, capture_output=True, text=True)
    assert proc.returncode == 0, f"dbt build failed:\n{proc.stdout}\n{proc.stderr}"


def test_incident_state_machine_and_correlation(tmp_path: Path):
    """Verify:
    - 2 flagged minutes -> NO incident
    - Low-traffic burst (10 reqs < 20 min_requests) -> NO incident
    - 3 flagged minutes + 4 quiet + 1 flagged -> 1 incident (stays open across 4 quiet mins)
    - 5 quiet minutes -> closes incident; next 3 flagged -> separate 2nd incident
    - Cascading payments (500) + orders (502/500) + gateway -> correlated 1 SEV-1 with root_service='payments'
    """
    specs: list[tuple[int, str, int, int, int]] = []

    # Build 15 healthy baseline minutes (0..14) for all 3 services (30 reqs/min, 0 errors, 50ms)
    for m in range(15):
        for svc in ("gateway", "orders", "payments"):
            specs.append((m, svc, 30, 0, 50))

    # Minutes 15..16: 2 flagged minutes on payments (should NOT open an incident)
    for m in (15, 16):
        specs.append((m, "payments", 30, 15, 50))
        specs.append((m, "orders", 30, 0, 50))
        specs.append((m, "gateway", 30, 0, 50))

    # Minutes 17..26: 10 healthy minutes
    for m in range(17, 27):
        for svc in ("gateway", "orders", "payments"):
            specs.append((m, svc, 30, 0, 50))

    # Minutes 27..29: Low-traffic error burst (10 reqs < 20) -> should NOT flag
    for m in (27, 28, 29):
        specs.append((m, "payments", 10, 8, 50))
        specs.append((m, "orders", 30, 0, 50))
        specs.append((m, "gateway", 30, 0, 50))

    # Minutes 30..39: 10 healthy minutes
    for m in range(30, 40):
        for svc in ("gateway", "orders", "payments"):
            specs.append((m, svc, 30, 0, 50))

    # Incident 1:
    # Minutes 40..42 (3 flagged on payments + orders + gateway)
    # Minutes 43..46 (4 quiet minutes -> stays open!)
    # Minute 47 (1 flagged -> bridges into Incident 1)
    for m in (40, 41, 42, 47):
        specs.append((m, "payments", 30, 15, 50))  # 50% own 500s
        specs.append((m, "orders", 30, 12, 50))    # cascading errors
        specs.append((m, "gateway", 30, 10, 50))   # cascading errors
    for m in (43, 44, 45, 46):
        for svc in ("gateway", "orders", "payments"):
            specs.append((m, svc, 30, 0, 50))

    # Minutes 48..52: 5 quiet minutes -> closes Incident 1!
    for m in range(48, 53):
        for svc in ("gateway", "orders", "payments"):
            specs.append((m, svc, 30, 0, 50))

    # Incident 2 (separate): Minutes 53..55 -> 3 flagged latency spike minutes on payments
    for m in (53, 54, 55):
        specs.append((m, "payments", 30, 0, 2000))
        specs.append((m, "orders", 30, 0, 50))
        specs.append((m, "gateway", 30, 0, 50))

    bronze_dir = _write_synthetic_bronze(tmp_path / "bronze", specs)
    duckdb_path = tmp_path / "test.duckdb"
    _run_dbt_build(bronze_dir, duckdb_path)

    con = duckdb.connect(str(duckdb_path), read_only=True)
    con.execute("SET TimeZone = 'UTC'")
    incidents = con.execute(
        """
        SELECT status, root_service, affected_services, anomaly_kind, severity, start_ts, end_ts, top_fingerprint
        FROM main_gold.incidents
        ORDER BY start_ts
        """
    ).fetchall()
    con.close()

    assert len(incidents) == 2

    # Incident 1: correlated across all 3, root_service=payments, SEV-1, bridged across 4 quiet mins (40..47)
    inc1 = incidents[0]
    assert inc1[0] == "CLOSED"  # trailing minutes 48..55 (>5m after 47)
    assert inc1[1] == "payments"
    assert inc1[2] == "gateway,orders,payments"
    assert inc1[3] == "error_burst"
    assert inc1[4] == "SEV-1"
    assert inc1[5].minute == 40
    assert inc1[6].minute == 47
    assert inc1[7] == "Query failed for order <ID>: deadlock detected"

    # Incident 2: pure latency spike on payments, OPEN (latest_open_minute=56, end_ts=55 -> <5m quiet)
    inc2 = incidents[1]
    assert inc2[0] == "OPEN"
    assert inc2[1] == "payments"
    assert inc2[3] == "latency_spike"
    assert inc2[4] == "SEV-2"  # single service, peak p95 >= 1000
    assert inc2[5].minute == 53
    assert inc2[6].minute == 55
    assert inc2[7] == "Latency spike (no error burst)"


def test_latest_incident_closes_after_five_quiet_minutes(tmp_path: Path):
    """When the latest incident is followed by >= 5 quiet minutes, it must auto-close."""
    specs: list[tuple[int, str, int, int, int]] = []

    # 15 healthy baseline minutes (0..14)
    for m in range(15):
        for svc in ("gateway", "orders", "payments"):
            specs.append((m, svc, 30, 0, 50))

    # 3 anomalous minutes (15..17) on payments
    for m in (15, 16, 17):
        specs.append((m, "payments", 30, 15, 50))
        specs.append((m, "orders", 30, 0, 50))
        specs.append((m, "gateway", 30, 0, 50))

    # 5 quiet minutes (18..22) -> latest completed minute is 22; 22 - 17 = 5m -> CLOSED
    for m in range(18, 23):
        for svc in ("gateway", "orders", "payments"):
            specs.append((m, svc, 30, 0, 50))

    bronze_dir = _write_synthetic_bronze(tmp_path / "bronze", specs)
    duckdb_path = tmp_path / "close_test.duckdb"
    _run_dbt_build(bronze_dir, duckdb_path)

    con = duckdb.connect(str(duckdb_path), read_only=True)
    con.execute("SET TimeZone = 'UTC'")
    rows = con.execute("SELECT status, root_service, start_ts, end_ts FROM main_gold.incidents").fetchall()
    con.close()

    assert len(rows) == 1
    assert rows[0][0] == "CLOSED"
    assert rows[0][1] == "payments"
    assert rows[0][2].minute == 15
    assert rows[0][3].minute == 17
