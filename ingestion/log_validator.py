"""Pydantic-backed JSON-line validator for LogPulse Bronze ingestion."""
from __future__ import annotations

import json
from datetime import datetime, timezone
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator

VALID_LEVELS = {"DEBUG", "INFO", "WARN", "WARNING", "ERROR", "CRITICAL"}


class LogEvent(BaseModel):
    model_config = ConfigDict(extra="ignore")

    ts: datetime
    service: str = Field(min_length=1)
    level: str
    status: int = Field(ge=100, le=599)
    latency_ms: int = Field(ge=0)
    trace_id: str = Field(min_length=1)
    msg: str

    @field_validator("ts", mode="before")
    @classmethod
    def _parse_utc(cls, v: Any) -> datetime:
        if not isinstance(v, str) or not v.strip():
            raise ValueError("invalid_timestamp")
        dt = datetime.fromisoformat(v.strip().replace("Z", "+00:00"))
        return dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)

    @field_validator("service", "trace_id", mode="before")
    @classmethod
    def _strip_non_empty(cls, v: Any) -> str:
        if not isinstance(v, str) or not v.strip():
            raise ValueError("must be a non-empty string")
        return v.strip()

    @field_validator("level", mode="before")
    @classmethod
    def _norm_level(cls, v: Any) -> str:
        if not isinstance(v, str) or v.strip().upper() not in VALID_LEVELS:
            raise ValueError("invalid_level")
        return v.strip().upper()

    @field_validator("status", mode="before")
    @classmethod
    def _strict_int(cls, v: Any) -> int:
        if isinstance(v, bool) or not isinstance(v, int):
            raise ValueError("must be an integer")
        return v

    @field_validator("latency_ms", mode="before")
    @classmethod
    def _round_latency(cls, v: Any) -> int:
        if isinstance(v, bool) or not isinstance(v, (int, float)):
            raise ValueError("must be numeric")
        return int(round(v))


def _rejected(clean: str, source_file: str, byte_offset: int, reason: str, ts: datetime) -> dict[str, Any]:
    return {
        "raw_line": clean,
        "source_file": source_file,
        "byte_offset": byte_offset,
        "error_reason": reason,
        "ingested_at": ts,
    }


def parse_line(
    raw_line: str, source_file: str, byte_offset: int, ingested_at: datetime | None = None
) -> tuple[dict[str, Any] | None, dict[str, Any] | None]:
    """Validate one JSON log line, returning (valid_row, None) or (None, rejected_row)."""
    now_utc = ingested_at or datetime.now(timezone.utc)
    clean = raw_line.rstrip("\r\n")
    if not clean.strip():
        return None, _rejected(clean, source_file, byte_offset, "empty_line", now_utc)
    try:
        payload = json.loads(clean)
    except json.JSONDecodeError as exc:
        return None, _rejected(clean, source_file, byte_offset, f"invalid_json: {exc.msg}", now_utc)
    if not isinstance(payload, dict):
        return None, _rejected(clean, source_file, byte_offset, "json_not_object", now_utc)
    try:
        event = LogEvent.model_validate(payload)
    except ValidationError as exc:
        err = exc.errors()[0]
        field = str(err["loc"][0]) if err.get("loc") else "record"
        if err.get("type") == "missing":
            reason = f"missing_fields: {field}"
        elif field == "ts":
            reason = "invalid_timestamp"
        else:
            reason = f"invalid_{field}"
        return None, _rejected(clean, source_file, byte_offset, reason, now_utc)

    return {**event.model_dump(), "source_file": source_file, "byte_offset": byte_offset, "ingested_at": now_utc}, None
