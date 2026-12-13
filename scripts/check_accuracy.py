"""Evaluate Gold incidents against simulator/historical_logs.py's incidents_truth.json.

Measures precision, recall, F1, and detection delay (in minutes) on the
2-day historical backfill dataset.

Usage:
    python scripts/check_accuracy.py --duckdb data/logpulse.duckdb --truth logs/backfill/incidents_truth.json
"""
from __future__ import annotations

import argparse
import json
from datetime import datetime, timedelta
from pathlib import Path

import duckdb


def _parse_iso(ts: str) -> datetime:
    return datetime.fromisoformat(ts.replace("Z", "+00:00"))


def evaluate(duckdb_path: Path, truth_path: Path, tolerance_minutes: int = 5) -> dict:
    truth_items = json.loads(truth_path.read_text(encoding="utf-8"))
    con = duckdb.connect(str(duckdb_path), read_only=True)
    con.execute("SET TimeZone = 'UTC'")
    detected = con.execute(
        """
        SELECT
            incident_id,
            status,
            root_service,
            affected_services,
            anomaly_kind,
            severity,
            start_ts,
            end_ts,
            peak_error_rate,
            peak_p95_latency_ms,
            top_fingerprint
        FROM main_gold.incidents
        ORDER BY start_ts
        """
    ).fetchall()
    con.close()

    tol = timedelta(minutes=tolerance_minutes)
    matched_truth: set[int] = set()
    matched_det: set[int] = set()
    delays_min: list[float] = []

    for d_idx, det in enumerate(detected):
        _, _, root_svc, affected_csv, _, _, d_start, d_end, *_ = det
        affected = set(affected_csv.split(",")) if affected_csv else set()
        for t_idx, tr in enumerate(truth_items):
            if t_idx in matched_truth:
                continue
            t_start = _parse_iso(tr["start"])
            t_end = _parse_iso(tr["end"])
            # Overlap with tolerance AND truth service is root or affected
            overlaps = (d_start <= t_end + tol) and (d_end >= t_start - tol)
            svc_match = tr["service"] == root_svc or tr["service"] in affected
            if overlaps and svc_match:
                matched_truth.add(t_idx)
                matched_det.add(d_idx)
                delay = max(0.0, (d_start - t_start).total_seconds() / 60.0)
                delays_min.append(delay)
                break

    tp = len(matched_truth)
    fp = len(detected) - len(matched_det)
    fn = len(truth_items) - tp
    precision = tp / (tp + fp) if (tp + fp) else 0.0
    recall = tp / (tp + fn) if (tp + fn) else 0.0
    avg_delay = sum(delays_min) / len(delays_min) if delays_min else None

    print("=== Ground-Truth Incident Evaluation ===")
    print(f"Truth incidents:    {len(truth_items)}")
    print(f"Detected incidents: {len(detected)}")
    print(f"True positives:     {tp}  |  False positives: {fp}  |  Missed: {fn}")
    print(f"Precision:          {precision * 100:.1f}%")
    print(f"Recall:             {recall * 100:.1f}%")
    if avg_delay is not None:
        print(f"Avg detect delay:   {avg_delay:.1f} min")
    print()
    print("Detected incidents:")
    for det in detected:
        inc_id, status, root_svc, affected, kind, sev, d_start, d_end, err_r, p95, fp_txt = det
        print(
            f"  [{sev}] {status:<6} root={root_svc:<8} affected={affected:<23} "
            f"{kind:<13} {d_start} -> {d_end} (err={err_r:.1%}, p95={p95}ms) | {fp_txt}"
        )

    return {
        "truth_count": len(truth_items),
        "detected_count": len(detected),
        "tp": tp,
        "fp": fp,
        "fn": fn,
        "precision": precision,
        "recall": recall,
        "avg_delay_min": avg_delay,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Evaluate Gold incidents vs incidents_truth.json")
    parser.add_argument("--duckdb", default="data/logpulse.duckdb")
    parser.add_argument("--truth", default="logs/backfill/incidents_truth.json")
    args = parser.parse_args()
    evaluate(Path(args.duckdb), Path(args.truth))


if __name__ == "__main__":
    main()
