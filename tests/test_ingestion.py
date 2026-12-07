"""Unit and integration tests for LogPulse Bronze ingestion."""
from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path

import duckdb
import pytest

from ingestion.ingest import ingest_once
from ingestion.offsets import load_offsets, read_new_lines, save_offsets
from ingestion.parser import parse_line


def _sample_record(**overrides) -> dict:
    base = {
        "ts": "2026-12-06T10:25:30.269+00:00",
        "service": "payments",
        "level": "INFO",
        "status": 200,
        "latency_ms": 42,
        "trace_id": "458603c5",
        "msg": "payments request ok for order 12345",
    }
    base.update(overrides)
    return base


# --- Parser tests ------------------------------------------------------------


def test_parse_valid_line_normalizes_utc_and_level():
    # +05:30 timestamp should be converted to UTC (10:25:30 -> 04:55:30 UTC)
    raw = json.dumps(_sample_record(ts="2026-12-06T10:25:30.500+05:30", level="warn")) + "\n"
    valid, rejected = parse_line(raw, source_file="payments.log", byte_offset=128)

    assert rejected is None
    assert valid is not None
    assert valid["ts"] == datetime(2026, 12, 6, 4, 55, 30, 500000, tzinfo=timezone.utc)
    assert valid["level"] == "WARN"
    assert valid["status"] == 200
    assert valid["latency_ms"] == 42
    assert valid["source_file"] == "payments.log"
    assert valid["byte_offset"] == 128


def test_parse_truncated_json_goes_to_rejected():
    broken = json.dumps(_sample_record())[:-1]  # missing closing '}'
    valid, rejected = parse_line(broken, source_file="orders.log", byte_offset=512)

    assert valid is None
    assert rejected is not None
    assert rejected["source_file"] == "orders.log"
    assert rejected["byte_offset"] == 512
    assert rejected["error_reason"].startswith("invalid_json")
    assert rejected["raw_line"] == broken


@pytest.mark.parametrize(
    "overrides,expected_prefix",
    [
        ({"ts": "not-a-timestamp"}, "invalid_timestamp"),
        ({"service": ""}, "invalid_service"),
        ({"level": "TRACE"}, "invalid_level"),
        ({"status": True}, "invalid_status"),
        ({"status": 999}, "invalid_status"),
        ({"latency_ms": -5}, "invalid_latency_ms"),
        ({"trace_id": "   "}, "invalid_trace_id"),
    ],
)
def test_parse_invalid_fields_rejected(overrides, expected_prefix):
    raw = json.dumps(_sample_record(**overrides))
    valid, rejected = parse_line(raw, source_file="gateway.log", byte_offset=0)
    assert valid is None
    assert rejected is not None
    assert rejected["error_reason"].startswith(expected_prefix)


def test_parse_missing_required_field_rejected():
    rec = _sample_record()
    del rec["trace_id"]
    valid, rejected = parse_line(json.dumps(rec), source_file="gateway.log", byte_offset=10)
    assert valid is None
    assert rejected is not None
    assert "missing_fields" in rejected["error_reason"]
    assert "trace_id" in rejected["error_reason"]


# --- Offset reader tests -----------------------------------------------------


def test_read_new_lines_skips_incomplete_trailing_line(tmp_path: Path):
    log_file = tmp_path / "payments.log"
    line1 = json.dumps(_sample_record(trace_id="aaaa1111")) + "\n"
    partial = '{"ts": "2026-12-06T10:26:00'  # no trailing newline yet
    log_file.write_bytes((line1 + partial).encode("utf-8"))

    lines, new_offset, was_reset = read_new_lines(log_file, saved_offset=0)
    assert not was_reset
    assert len(lines) == 1
    assert lines[0][0] == 0
    assert new_offset == len(line1.encode("utf-8"))

    # Finish writing the second line and verify it is picked up cleanly
    rest = '+00:00", "service": "payments"}\n'
    with open(log_file, "ab") as fh:
        fh.write(rest.encode("utf-8"))

    lines2, new_offset2, was_reset2 = read_new_lines(log_file, saved_offset=new_offset)
    assert not was_reset2
    assert len(lines2) == 1
    assert lines2[0][0] == new_offset
    assert new_offset2 == log_file.stat().st_size


def test_read_new_lines_resets_when_file_truncated(tmp_path: Path):
    log_file = tmp_path / "orders.log"
    log_file.write_bytes(b"line1\r\nline2\r\nline3\r\n")
    _, offset_after_first, _ = read_new_lines(log_file, saved_offset=0)
    assert offset_after_first == len(b"line1\r\nline2\r\nline3\r\n")

    # Simulate log rotation / truncation to a smaller file
    log_file.write_bytes(b"fresh\n")
    lines, new_offset, was_reset = read_new_lines(log_file, saved_offset=offset_after_first)
    assert was_reset is True
    assert len(lines) == 1
    assert lines[0] == (0, "fresh\n")
    assert new_offset == len(b"fresh\n")


def test_offsets_roundtrip_atomic_save(tmp_path: Path):
    state = tmp_path / "state" / "offsets.json"
    assert load_offsets(state) == {}
    save_offsets(state, {"payments.log": 1024, "orders.log": 2048})
    assert load_offsets(state) == {"payments.log": 1024, "orders.log": 2048}
    assert not (tmp_path / "state" / "offsets.json.tmp").exists()


# --- End-to-end ingestion & idempotency tests --------------------------------


def test_ingest_once_partitions_parquet_and_is_idempotent(tmp_path: Path):
    log_dir = tmp_path / "logs"
    out_dir = tmp_path / "bronze"
    state_file = tmp_path / "state" / "offsets.json"
    log_dir.mkdir()

    # Two valid lines in different UTC hours + one malformed line
    line_hr10 = json.dumps(_sample_record(ts="2026-12-06T10:15:00+00:00", trace_id="t1"))
    line_hr11 = json.dumps(_sample_record(ts="2026-12-06T11:05:00+00:00", trace_id="t2", status=500, level="ERROR"))
    line_bad = '{"ts": "2026-12-06T11:05:01+00:00", "service": "payments"'  # broken JSON
    (log_dir / "payments.log").write_text(
        "\n".join([line_hr10, line_hr11, line_bad]) + "\n", encoding="utf-8"
    )

    # First run: ingests 2 valid (across 2 hr partitions) + 1 rejected
    stats1 = ingest_once(log_dir=log_dir, out_dir=out_dir, state_path=state_file)
    assert stats1.files_scanned == 1
    assert stats1.lines_read == 3
    assert stats1.valid_rows == 2
    assert stats1.rejected_rows == 1
    assert stats1.parquet_files_written == 3  # 2 raw partitions + 1 rejected partition

    # Second run with no new lines: must be a complete no-op (idempotent)
    stats2 = ingest_once(log_dir=log_dir, out_dir=out_dir, state_path=state_file)
    assert stats2.lines_read == 0
    assert stats2.valid_rows == 0
    assert stats2.rejected_rows == 0
    assert stats2.parquet_files_written == 0

    # Verify DuckDB can read Hive-partitioned Parquet cleanly
    con = duckdb.connect()
    raw_glob = (out_dir / "raw_logs" / "**" / "*.parquet").as_posix()
    rej_glob = (out_dir / "rejected_logs" / "**" / "*.parquet").as_posix()

    raw_rows = con.execute(
        f"SELECT dt, hr, trace_id, status FROM read_parquet('{raw_glob}', hive_partitioning=true) ORDER BY trace_id"
    ).fetchall()
    assert len(raw_rows) == 2
    assert (str(raw_rows[0][0]), str(raw_rows[0][1]), raw_rows[0][2], raw_rows[0][3]) == (
        "2026-12-06",
        "10",
        "t1",
        200,
    )
    assert (str(raw_rows[1][0]), str(raw_rows[1][1]), raw_rows[1][2], raw_rows[1][3]) == (
        "2026-12-06",
        "11",
        "t2",
        500,
    )

    rej_rows = con.execute(
        f"SELECT source_file, error_reason FROM read_parquet('{rej_glob}', hive_partitioning=true)"
    ).fetchall()
    assert len(rej_rows) == 1
    assert rej_rows[0][0] == "payments.log"
    assert rej_rows[0][1].startswith("invalid_json")
    con.close()
