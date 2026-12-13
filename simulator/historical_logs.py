"""Generate days of historical logs in seconds, with hidden incidents.

Writes the same JSON line format as the live services, with timestamps in the
past, and saves the planned incidents to incidents_truth.json so you can check
whether your pipeline finds them.

Usage:  python simulator\\historical_logs.py --days 2 --rpm 120 --incidents 3 --out logs\\backfill
"""
import argparse
import json
import math
import os
import random
from datetime import datetime, timedelta, timezone

CHAIN = ["gateway", "orders", "payments"]  # gateway calls orders calls payments
BASE_ERROR_RATE = 0.01
MALFORMED_RATE = 0.005


def daily_factor(dt: datetime) -> float:
    hour = dt.hour + dt.minute / 60
    return 0.6 + 0.4 * math.sin((hour - 9) / 24 * 2 * math.pi)


def error_message(service: str, rnd: random.Random) -> str:
    return rnd.choice([
        f"ConnectionTimeout to db-{service}:5432",
        f"Query failed for order {rnd.randint(10000, 99999)}: deadlock detected",
        f"Upstream returned 503 for user {rnd.randint(1000, 9999)}",
    ])


def plan_incidents(start: datetime, end: datetime, n: int, rnd: random.Random) -> list:
    earliest = start + timedelta(hours=1)  # leave time to learn a baseline first
    latest = end - timedelta(minutes=40)
    span = (latest - earliest).total_seconds()
    if n <= 0 or span <= 0:
        return []
    slot = span / n
    incidents = []
    for k in range(n):
        begin = earliest + timedelta(seconds=slot * k + rnd.uniform(0, slot * 0.6))
        begin = begin.replace(second=0, microsecond=0)
        kind = rnd.choice(["error_burst", "latency_spike"])
        incidents.append({
            "service": rnd.choice(CHAIN),
            "kind": kind,
            "start": begin.isoformat(),
            "end": (begin + timedelta(minutes=rnd.randint(8, 20))).isoformat(),
            "error_rate": 0.4 if kind == "error_burst" else None,
            "extra_latency_ms": 1500 if kind == "latency_spike" else 0,
        })
    return incidents


def simulate_request(start_t, trace_id, err, extra, rnd, out) -> None:
    """Mirror services/app.py: each service works, maybe fails, calls the next."""

    def handle(idx: int):
        svc = CHAIN[idx]
        own = rnd.uniform(20, 120) + extra[svc]
        if rnd.random() < err[svc]:
            out.append((svc, "ERROR", 500, own, error_message(svc, rnd)))
            return 500, own
        if idx + 1 < len(CHAIN):
            status, down = handle(idx + 1)
            total = own + down
            if status >= 500:
                out.append((svc, "WARN", 502, total,
                            f"Downstream call failed (HTTP {status}) for order {rnd.randint(10000, 99999)}"))
                return 502, total
            out.append((svc, "INFO", 200, total, f"{svc} request ok for order {rnd.randint(10000, 99999)}"))
            return 200, total
        out.append((svc, "INFO", 200, own, f"{svc} request ok for order {rnd.randint(10000, 99999)}"))
        return 200, own

    handle(0)


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--days", type=float, default=2.0, help="how much history to create")
    p.add_argument("--rpm", type=int, default=120, help="peak requests per minute at the gateway")
    p.add_argument("--incidents", type=int, default=3, help="number of hidden incidents")
    p.add_argument("--out", default=os.path.join("logs", "backfill"))
    p.add_argument("--seed", type=int, default=42)
    args = p.parse_args()

    rnd = random.Random(args.seed)
    end = datetime.now(timezone.utc).replace(second=0, microsecond=0)
    start = end - timedelta(days=args.days)
    incidents = plan_incidents(start, end, args.incidents, rnd)
    windows = [(datetime.fromisoformat(i["start"]), datetime.fromisoformat(i["end"]), i) for i in incidents]

    os.makedirs(args.out, exist_ok=True)
    files = {s: open(os.path.join(args.out, f"{s}.log"), "w", buffering=1 << 20) for s in CHAIN}
    counts = {s: 0 for s in CHAIN}

    minute = start
    while minute < end:
        err = {s: BASE_ERROR_RATE for s in CHAIN}
        extra = {s: 0 for s in CHAIN}
        for w_start, w_end, inc in windows:
            if w_start <= minute < w_end:
                if inc["error_rate"] is not None:
                    err[inc["service"]] = inc["error_rate"]
                extra[inc["service"]] += inc["extra_latency_ms"]

        n_requests = max(1, int(args.rpm * daily_factor(minute) * rnd.uniform(0.85, 1.15)))
        records = []
        for _ in range(n_requests):
            started = minute + timedelta(seconds=rnd.uniform(0, 59.9))
            trace_id = "%08x" % rnd.getrandbits(32)
            events = []
            simulate_request(started, trace_id, err, extra, rnd, events)
            for svc, level, status, lat, msg in events:
                ts = started + timedelta(milliseconds=lat)  # logged when the call finishes
                records.append((ts, svc, level, status, lat, trace_id, msg))
        records.sort(key=lambda r: r[0])

        for ts, svc, level, status, lat, trace_id, msg in records:
            line = json.dumps({"ts": ts.isoformat(timespec="milliseconds"), "service": svc,
                               "level": level, "status": status, "latency_ms": round(lat),
                               "trace_id": trace_id, "msg": msg})
            if rnd.random() < MALFORMED_RATE:
                line = line[:-1]  # broken on purpose
            files[svc].write(line + "\n")
            counts[svc] += 1
        minute += timedelta(minutes=1)

    for f in files.values():
        f.close()
    truth_path = os.path.join(args.out, "incidents_truth.json")
    with open(truth_path, "w") as f:
        json.dump(incidents, f, indent=2)

    print(f"Wrote logs to {args.out}: " + ", ".join(f"{s}={n:,} lines" for s, n in counts.items()))
    print(f"Planned incidents saved to {truth_path}:")
    for i in incidents:
        print(f"  {i['kind']:<13} {i['service']:<9} {i['start']} -> {i['end']}")


if __name__ == "__main__":
    main()
