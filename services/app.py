"""LogPulse demo service.

One codebase, run as several services (gateway, orders, payments) by changing
environment variables. Every request writes one JSON log line to a file.
"""
import asyncio
import json
import os
import random
import time
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timezone

import httpx
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

SERVICE = os.getenv("SERVICE_NAME", "gateway")
DOWNSTREAM_URL = os.getenv("DOWNSTREAM_URL", "")  # e.g. http://localhost:8001
LOG_PATH = os.getenv("LOG_PATH", f"./logs/{SERVICE}.log")
MALFORMED_RATE = float(os.getenv("MALFORMED_RATE", "0.005"))  # broken lines, on purpose
BASE_ERROR_RATE = float(os.getenv("BASE_ERROR_RATE", "0.01"))  # normal background errors

os.makedirs(os.path.dirname(LOG_PATH) or ".", exist_ok=True)
log_file = open(LOG_PATH, "a", buffering=1)  # line-buffered: each line is written at once

# Failure switches, changed at runtime through /admin/chaos
chaos = {"error_rate": BASE_ERROR_RATE, "extra_latency_ms": 0}

client = httpx.AsyncClient(timeout=5.0)


@asynccontextmanager
async def lifespan(app: FastAPI):
    yield
    await client.aclose()
    log_file.close()


app = FastAPI(title=f"LogPulse demo: {SERVICE}", lifespan=lifespan)


def write_log(level: str, msg: str, status: int, latency_ms: float, trace_id: str) -> None:
    record = {
        "ts": datetime.now(timezone.utc).isoformat(timespec="milliseconds"),
        "service": SERVICE,
        "level": level,
        "status": status,
        "latency_ms": round(latency_ms),
        "trace_id": trace_id,
        "msg": msg,
    }
    line = json.dumps(record)
    if random.random() < MALFORMED_RATE:
        line = line[:-1]  # drop the closing brace: invalid JSON, on purpose
    log_file.write(line + "\n")


def error_message() -> str:
    # Ids change on every line, so your fingerprinting step has real work to do.
    return random.choice([
        f"ConnectionTimeout to db-{SERVICE}:5432",
        f"Query failed for order {random.randint(10000, 99999)}: deadlock detected",
        f"Upstream returned 503 for user {random.randint(1000, 9999)}",
    ])


def elapsed_ms(start: float) -> float:
    return (time.perf_counter() - start) * 1000


@app.get("/work")
async def work(request: Request):
    trace_id = request.headers.get("x-trace-id", uuid.uuid4().hex[:8])
    start = time.perf_counter()

    # Simulated work: normal latency plus any injected latency
    await asyncio.sleep((random.uniform(20, 120) + chaos["extra_latency_ms"]) / 1000)

    # Failure (a small background rate, or whatever /admin/chaos set)
    if random.random() < chaos["error_rate"]:
        write_log("ERROR", error_message(), 500, elapsed_ms(start), trace_id)
        return JSONResponse({"ok": False}, status_code=500)

    # Call the next service in the chain, if there is one
    if DOWNSTREAM_URL:
        try:
            resp = await client.get(
                f"{DOWNSTREAM_URL}/work", headers={"x-trace-id": trace_id}
            )
            if resp.status_code >= 500:
                write_log(
                    "WARN",
                    f"Downstream call failed (HTTP {resp.status_code}) for order {random.randint(10000, 99999)}",
                    502, elapsed_ms(start), trace_id,
                )
                return JSONResponse({"ok": False}, status_code=502)
        except httpx.HTTPError:
            write_log("ERROR", "ConnectionTimeout calling downstream service", 504,
                      elapsed_ms(start), trace_id)
            return JSONResponse({"ok": False}, status_code=504)

    write_log("INFO", f"{SERVICE} request ok for order {random.randint(10000, 99999)}",
              200, elapsed_ms(start), trace_id)
    return {"ok": True}


@app.post("/admin/chaos")
async def set_chaos(error_rate: float | None = None, extra_latency_ms: int = 0):
    """Flip failure switches. With no parameters it resets to normal.

    Example: POST /admin/chaos?error_rate=0.4
    """
    rate = BASE_ERROR_RATE if error_rate is None else error_rate
    chaos["error_rate"] = max(0.0, min(1.0, rate))
    chaos["extra_latency_ms"] = max(0, extra_latency_ms)
    return chaos


@app.get("/health")
async def health():
    return {"service": SERVICE, "chaos": chaos}
