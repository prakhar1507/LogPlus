"""Quick DuckDB exploration queries over Bronze Parquet datasets.

Usage:
    python -m ingestion.explore_bronze --bronze-dir data/bronze
"""
from __future__ import annotations

import argparse
import time
from pathlib import Path

import duckdb


def run_exploration(bronze_dir: Path) -> None:
    raw_glob = (bronze_dir / "raw_logs" / "**" / "*.parquet").as_posix()
    rej_glob = (bronze_dir / "rejected_logs" / "**" / "*.parquet").as_posix()

    raw_files = list((bronze_dir / "raw_logs").rglob("*.parquet"))
    rej_files = list((bronze_dir / "rejected_logs").rglob("*.parquet"))
    if not raw_files:
        print(f"No Parquet files found under {bronze_dir / 'raw_logs'}")
        return

    con = duckdb.connect()
    con.execute("SET TimeZone = 'UTC'")

    t0 = time.perf_counter()
    raw_count, min_ts, max_ts, part_count = con.execute(
        f"""
        SELECT
            count(*) AS total_rows,
            min(ts) AS min_ts,
            max(ts) AS max_ts,
            count(DISTINCT (dt, hr)) AS partitions
        FROM read_parquet('{raw_glob}', hive_partitioning = true)
        """
    ).fetchone()
    summary_ms = (time.perf_counter() - t0) * 1000

    rej_count = 0
    if rej_files:
        rej_count = con.execute(
            f"SELECT count(*) FROM read_parquet('{rej_glob}', hive_partitioning = true)"
        ).fetchone()[0]

    total = raw_count + rej_count
    rej_pct = (rej_count / total * 100.0) if total else 0.0

    print("=== Bronze Summary ===")
    print(f"Valid rows:      {raw_count:,}")
    print(f"Rejected rows:   {rej_count:,} ({rej_pct:.2f}%)")
    print(f"Partitions:      {part_count} (dt/hr folders, {len(raw_files)} raw parquet files)")
    print(f"Time span (UTC): {min_ts} -> {max_ts}")
    print(f"Summary query:   {summary_ms:.1f} ms")
    print()

    t1 = time.perf_counter()
    svc_rows = con.execute(
        f"""
        SELECT
            service,
            count(*) AS requests,
            count(*) FILTER (WHERE status >= 500) AS errors_5xx,
            round(100.0 * count(*) FILTER (WHERE status >= 500) / count(*), 2) AS error_pct,
            round(quantile_cont(latency_ms, 0.95), 1) AS p95_ms
        FROM read_parquet('{raw_glob}', hive_partitioning = true)
        GROUP BY service
        ORDER BY service
        """
    ).fetchall()
    svc_ms = (time.perf_counter() - t1) * 1000

    print(f"=== Per-Service Breakdown (query: {svc_ms:.1f} ms) ===")
    print(f"{'service':<12} {'requests':>10} {'errors_5xx':>12} {'error_%':>9} {'p95_ms':>9}")
    for service, reqs, errs, err_pct, p95 in svc_rows:
        print(f"{service:<12} {reqs:>10,} {errs:>12,} {err_pct:>8.2f}% {p95:>9.1f}")

    if rej_files:
        print()
        print("=== Top Rejection Reasons ===")
        reasons = con.execute(
            f"""
            SELECT error_reason, count(*) AS cnt
            FROM read_parquet('{rej_glob}', hive_partitioning = true)
            GROUP BY error_reason
            ORDER BY cnt DESC
            LIMIT 5
            """
        ).fetchall()
        for reason, cnt in reasons:
            print(f"  {cnt:>6,}  {reason}")

    con.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="Explore LogPulse Bronze Parquet with DuckDB")
    parser.add_argument("--bronze-dir", default="data/bronze", help="Path to Bronze directory")
    args = parser.parse_args()
    run_exploration(Path(args.bronze_dir))


if __name__ == "__main__":
    main()
