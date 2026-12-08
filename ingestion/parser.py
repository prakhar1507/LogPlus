"""Safe JSON-line parser for LogPulse Bronze ingestion.

Validates every raw log line against the expected schema, normalizes timestamps
to UTC, and splits records cleanly into:
  - valid rows    -> data/bronze/raw_logs/
  - rejected rows -> data/bronze/rejected_logs/ (dead-letter queue)
"""
from __future__ import annotations

import json
from datetime import datetime, timezone
from typing import Any

REQUIRED_FIELDS = ("ts", "service", "level", "status", "latency_ms", "trace_id", "msg")
VALID_LEVELS = {"DEBUG", "INFO", "WARN", "WARNING", "ERROR", "CRITICAL"}


def _rejected(
    clean_line: str,
    source_file: str,
    byte_offset: int,
    error_reason: str,
    ingested_at: datetime,
) -> dict[str, Any]:
    return {
        "raw_line": clean_line,
        "source_file": source_file,
        "byte_offset": byte_offset,
        "error_reason": error_reason,
        "ingested_at": ingested_at,
    }


def _parse_utc_timestamp(value: Any) -> datetime | None:
    if not isinstance(value, str) or not value.strip():
        return None
    raw = value.strip()
    # Support trailing 'Z' as well as '+00:00' offsets
    if raw.endswith("Z"):
        raw = raw[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(raw)
    except ValueError:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def parse_line(
    raw_line: str,
    source_file: str,
    byte_offset: int,
    ingested_at: datetime | None = None,
) -> tuple[dict[str, Any] | None, dict[str, Any] | None]:
    """Parse and validate a single JSON log line.

    Returns (valid_row, None) on success, or (None, rejected_row) on failure.
    Never raises on malformed input.
    """
    now_utc = ingested_at or datetime.now(timezone.utc)
    clean_line = raw_line.rstrip("\r\n")

    if not clean_line.strip():
        return None, _rejected(clean_line, source_file, byte_offset, "empty_line", now_utc)

    try:
        payload = json.loads(clean_line)
    except json.JSONDecodeError as exc:
        return None, _rejected(
            clean_line, source_file, byte_offset, f"invalid_json: {exc.msg}", now_utc
        )

    if not isinstance(payload, dict):
        return None, _rejected(
            clean_line, source_file, byte_offset, "json_not_object", now_utc
        )

    missing = [f for f in REQUIRED_FIELDS if f not in payload or payload[f] is None]
    if missing:
        return None, _rejected(
            clean_line,
            source_file,
            byte_offset,
            f"missing_fields: {','.join(missing)}",
            now_utc,
        )

    ts_utc = _parse_utc_timestamp(payload["ts"])
    if ts_utc is None:
        return None, _rejected(
            clean_line, source_file, byte_offset, "invalid_timestamp", now_utc
        )

    service = payload["service"]
    if not isinstance(service, str) or not service.strip():
        return None, _rejected(
            clean_line, source_file, byte_offset, "invalid_service", now_utc
        )

    level = payload["level"]
    if not isinstance(level, str) or level.strip().upper() not in VALID_LEVELS:
        return None, _rejected(
            clean_line, source_file, byte_offset, "invalid_level", now_utc
        )
    level_norm = level.strip().upper()

    # In Python, bool is a subclass of int, so explicitly reject booleans.
    status = payload["status"]
    if isinstance(status, bool) or not isinstance(status, int) or not (100 <= status <= 599):
        return None, _rejected(
            clean_line, source_file, byte_offset, "invalid_status", now_utc
        )

    latency = payload["latency_ms"]
    if isinstance(latency, bool) or not isinstance(latency, (int, float)) or latency < 0:
        return None, _rejected(
            clean_line, source_file, byte_offset, "invalid_latency_ms", now_utc
        )

    trace_id = payload["trace_id"]
    if not isinstance(trace_id, str) or not trace_id.strip():
        return None, _rejected(
            clean_line, source_file, byte_offset, "invalid_trace_id", now_utc
        )

    msg = payload["msg"]
    if not isinstance(msg, str):
        return None, _rejected(
            clean_line, source_file, byte_offset, "invalid_msg", now_utc
        )

    valid_row = {
        "ts": ts_utc,
        "service": service.strip(),
        "level": level_norm,
        "status": status,
        "latency_ms": int(round(latency)),
        "trace_id": trace_id.strip(),
        "msg": msg,
        "source_file": source_file,
        "byte_offset": byte_offset,
        "ingested_at": now_utc,
    }
    return valid_row, None
