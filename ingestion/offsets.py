"""Byte-offset checkpointing and incremental log reader.

Tracks how many bytes have already been ingested from each .log file so that:
  1. Re-running ingestion never re-reads old lines (idempotency).
  2. Incomplete lines mid-write (no trailing newline yet) are left for the next run.
  3. Truncated or rotated log files (current size < saved offset) reset cleanly to 0.
  4. State updates are written atomically via temp file + os.replace().
"""
from __future__ import annotations

import json
import os
from pathlib import Path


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


def read_new_lines(
    log_path: Path, saved_offset: int
) -> tuple[list[tuple[int, str]], int, bool]:
    """Read only new, newline-terminated lines from log_path starting at saved_offset.

    Returns:
        lines: list of (byte_offset, decoded_line) pairs
        new_offset: byte position after the last complete line read
        was_reset: True if file size shrank below saved_offset (rotation/truncation)
    """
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
