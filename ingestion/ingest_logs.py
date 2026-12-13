"""Bronze micro-batch ingestion job & byte-offset checkpointing for LogPulse.

Reads new lines from *.log files using byte offsets (handling incomplete lines
and log rotation/truncation safely), validates them, writes atomic date/hour
Hive-partitioned Parquet batches to:
  - <out-dir>/raw_logs/dt=YYYY-MM-DD/hr=HH/*.parquet
  - <out-dir>/rejected_logs/dt=YYYY-MM-DD/hr=HH/*.parquet
and advances offsets.json ONLY after Parquet writes succeed.

Usage:
    python -m ingestion.ingest_logs --log-dir logs --out-dir data/bronze --state-file data/state/offsets.json
    python -m ingestion.ingest_logs --log-dir logs/backfill --out-dir data/bronze \
        --state-file data/state/backfill_offsets.json
"""
from __future__ import annotations

import argparse
import json
import os
import time
import uuid
from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from ingestion.log_validator import parse_line

RAW_LOGS_SCHEMA = pa.schema(
    [
        ("ts", pa.timestamp("us", tz="UTC")),
        ("service", pa.string()),
        ("level", pa.string()),
        ("status", pa.int32()),
        ("latency_ms", pa.int32()),
        ("trace_id", pa.string()),
        ("msg", pa.string()),
        ("source_file", pa.string()),
        ("byte_offset", pa.int64()),
        ("ingested_at", pa.timestamp("us", tz="UTC")),
    ]
)

REJECTED_LOGS_SCHEMA = pa.schema(
    [
        ("raw_line", pa.string()),
        ("source_file", pa.string()),
        ("byte_offset", pa.int64()),
        ("error_reason", pa.string()),
        ("ingested_at", pa.timestamp("us", tz="UTC")),
    ]
)


@dataclass
class IngestStats:
    files_scanned: int = 0
    lines_read: int = 0
    valid_rows: int = 0
    rejected_rows: int = 0
    parquet_files_written: int = 0
    files_reset: int = 0
    duration_sec: float = 0.0


def offset_key(log_path: Path) -> str:
    """Stable, cross-platform key for a log file inside offsets.json."""
    return log_path.resolve().as_posix()


def load_offsets(state_path: Path) -> dict[str, int]:
    """Load saved byte offsets from JSON, returning an empty dict if missing."""
    if not state_path.exists():
        return {}
    raw = json.loads(state_path.read_text(encoding="utf-8"))
    if not isinstance(raw, dict):
        raise ValueError(f"Expected JSON object in {state_path}")
    return {str(k): int(v) for k, v in raw.items()}


def save_offsets(state_path: Path, offsets: dict[str, int]) -> None:
    """Persist byte offsets atomically so a crash never corrupts the checkpoint."""
    state_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = state_path.with_name(state_path.name + ".tmp")
    data = json.dumps(offsets, indent=2, sort_keys=True)
    with open(tmp_path, "w", encoding="utf-8") as fh:
        fh.write(data)
        fh.flush()
        os.fsync(fh.fileno())
    os.replace(tmp_path, state_path)


def read_new_lines(log_path: Path, saved_offset: int) -> tuple[list[tuple[int, str]], int, bool]:
    """Read only new, newline-terminated lines from log_path starting at saved_offset."""
    file_size = log_path.stat().st_size
    was_reset = False

    if saved_offset < 0 or file_size < saved_offset:
        start_offset = 0
        was_reset = saved_offset > 0
    else:
        start_offset = saved_offset

    if file_size == start_offset:
        return [], start_offset, was_reset

    lines: list[tuple[int, str]] = []
    new_offset = start_offset

    # Binary mode guarantees exact byte offsets across Windows CRLF and UTF-8.
    with open(log_path, "rb") as fh:
        fh.seek(start_offset)
        while True:
            line_offset = fh.tell()
            raw_bytes = fh.readline()
            if not raw_bytes:
                break
            # Do not consume a partial line that a live service is still flushing.
            if not raw_bytes.endswith(b"\n"):
                break
            lines.append((line_offset, raw_bytes.decode("utf-8", errors="replace")))
            new_offset = fh.tell()

    return lines, new_offset, was_reset


def _write_partitioned_parquet(
    rows: list[dict[str, Any]],
    base_dir: Path,
    schema: pa.Schema,
    ts_field: str,
    batch_tag: str,
) -> int:
    """Group rows by UTC (dt, hr) and write each partition atomically."""
    if not rows:
        return 0

    buckets: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
    for row in rows:
        dt_val: datetime = row[ts_field]
        buckets[(dt_val.strftime("%Y-%m-%d"), dt_val.strftime("%H"))].append(row)

    written = 0
    for (dt_str, hr_str), part_rows in buckets.items():
        part_dir = base_dir / f"dt={dt_str}" / f"hr={hr_str}"
        part_dir.mkdir(parents=True, exist_ok=True)
        final_path = part_dir / f"part-{batch_tag}.parquet"
        tmp_path = part_dir / f".part-{batch_tag}.parquet.tmp"
        pq.write_table(pa.Table.from_pylist(part_rows, schema=schema), tmp_path, compression="snappy")
        os.replace(tmp_path, final_path)
        written += 1

    return written


def ingest_once(log_dir: Path, out_dir: Path, state_path: Path) -> IngestStats:
    """Run one micro-batch ingestion cycle over all *.log files in log_dir."""
    started = time.perf_counter()
    stats = IngestStats()
    if not log_dir.exists():
        stats.duration_sec = time.perf_counter() - started
        return stats

    offsets = load_offsets(state_path)
    log_files = sorted(p for p in log_dir.iterdir() if p.is_file() and p.suffix == ".log")
    run_id = uuid.uuid4().hex[:10]
    raw_dir, rejected_dir = out_dir / "raw_logs", out_dir / "rejected_logs"

    # Process one file at a time to keep RAM low on 8 GB machines and commit offsets per file.
    for log_path in log_files:
        stats.files_scanned += 1
        key = offset_key(log_path)
        new_lines, new_offset, was_reset = read_new_lines(log_path, offsets.get(key, 0))
        if was_reset:
            stats.files_reset += 1

        if not new_lines:
            if was_reset:
                offsets[key] = new_offset
                save_offsets(state_path, offsets)
            continue

        ingested_at = datetime.now(timezone.utc)
        valid_rows: list[dict[str, Any]] = []
        rejected_rows: list[dict[str, Any]] = []
        for line_offset, raw_line in new_lines:
            valid, rejected = parse_line(raw_line, log_path.name, line_offset, ingested_at)
            if valid is not None:
                valid_rows.append(valid)
            elif rejected is not None:
                rejected_rows.append(rejected)

        batch_tag = f"{log_path.stem}-{int(ingested_at.timestamp())}-{run_id}"
        written_raw = _write_partitioned_parquet(
            valid_rows, raw_dir, RAW_LOGS_SCHEMA, ts_field="ts", batch_tag=batch_tag
        )
        written_rej = _write_partitioned_parquet(
            rejected_rows, rejected_dir, REJECTED_LOGS_SCHEMA, ts_field="ingested_at", batch_tag=batch_tag
        )

        # Commit offset ONLY after Parquet files are safely in place.
        offsets[key] = new_offset
        save_offsets(state_path, offsets)

        stats.lines_read += len(new_lines)
        stats.valid_rows += len(valid_rows)
        stats.rejected_rows += len(rejected_rows)
        stats.parquet_files_written += written_raw + written_rej

    stats.duration_sec = time.perf_counter() - started
    return stats


def main() -> None:
    parser = argparse.ArgumentParser(description="LogPulse Bronze micro-batch ingestion")
    parser.add_argument("--log-dir", default="logs", help="Directory containing *.log files")
    parser.add_argument("--out-dir", default="data/bronze", help="Output Bronze directory")
    parser.add_argument("--state-file", default="data/state/offsets.json", help="Byte-offset JSON")
    parser.add_argument("--interval", type=float, default=0.0, help="Seconds between runs (0 = once)")
    args = parser.parse_args()

    log_dir, out_dir, state_path = Path(args.log_dir), Path(args.out_dir), Path(args.state_file)
    while True:
        stats = ingest_once(log_dir=log_dir, out_dir=out_dir, state_path=state_path)
        rate = stats.lines_read / stats.duration_sec if stats.duration_sec > 0 else 0.0
        rej_pct = (stats.rejected_rows / stats.lines_read * 100.0) if stats.lines_read else 0.0
        print(
            f"[ingest] files={stats.files_scanned} lines={stats.lines_read:,} "
            f"valid={stats.valid_rows:,} rejected={stats.rejected_rows:,} ({rej_pct:.2f}%) "
            f"parquet_files={stats.parquet_files_written} "
            f"time={stats.duration_sec:.2f}s ({rate:,.0f} lines/s)"
        )
        if args.interval <= 0:
            break
        try:
            time.sleep(args.interval)
        except KeyboardInterrupt:
            print("[ingest] stopped.")
            break


if __name__ == "__main__":
    main()
