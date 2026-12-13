"""Sends traffic to the gateway, shaped like a real day.

Each request travels gateway -> orders -> payments, so it produces about 3 log
lines. BASE_RPS=100 therefore gives roughly 300 log events per second at peak.

With PATTERN=1 (default) the rate follows a daily wave (quiet at night, busiest
mid-afternoon) and has short random bursts. Set PATTERN=0 for a flat rate.

Usage (PowerShell):  $env:BASE_RPS=100; python simulator\\live_traffic.py
"""
import asyncio
import math
import os
import random
import time
from datetime import datetime

import httpx

TARGET = os.getenv("TARGET", "http://localhost:8000")
BASE_RPS = float(os.getenv("BASE_RPS", "100"))
PATTERN = os.getenv("PATTERN", "1") == "1"
MAX_IN_FLIGHT = int(os.getenv("MAX_IN_FLIGHT", "300"))

state = {"burst_until": 0.0, "mult": 1.0, "next_check": 0.0}


def daily_factor() -> float:
    """0.2 (about 03:00) up to 1.0 (about 15:00), by local time."""
    now = datetime.now()
    hour = now.hour + now.minute / 60
    return 0.6 + 0.4 * math.sin((hour - 9) / 24 * 2 * math.pi)


def current_rps(now: float) -> float:
    if not PATTERN:
        return BASE_RPS
    if now >= state["next_check"]:
        state["next_check"] = now + 1.0
        # about one short burst every 5 minutes
        if now >= state["burst_until"] and random.random() < 1 / 300:
            state["burst_until"] = now + random.uniform(5, 15)
            state["mult"] = random.uniform(1.8, 2.5)
    mult = state["mult"] if now < state["burst_until"] else 1.0
    return max(1.0, BASE_RPS * daily_factor() * mult)


async def main() -> None:
    limit = asyncio.Semaphore(MAX_IN_FLIGHT)
    tasks: set = set()
    last_print = 0.0

    async with httpx.AsyncClient(timeout=10.0) as client:

        async def one_request() -> None:
            async with limit:
                try:
                    await client.get(f"{TARGET}/work")
                except httpx.HTTPError:
                    pass  # failures are expected during chaos runs

        next_t = time.perf_counter()
        while True:
            now = time.perf_counter()
            rps = current_rps(now)
            task = asyncio.create_task(one_request())
            tasks.add(task)
            task.add_done_callback(tasks.discard)

            if now - last_print >= 10:
                print(f"target rate: {rps:.0f} requests/sec", flush=True)
                last_print = now

            next_t += 1 / rps
            delay = next_t - time.perf_counter()
            if delay > 0:
                await asyncio.sleep(delay)
            elif delay < -1:  # fell far behind: reset instead of flooding
                next_t = time.perf_counter()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
