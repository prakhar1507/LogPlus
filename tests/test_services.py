"""Smoke tests for the demo service. Run from the project root:  pytest"""
import importlib
import json
import sys
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

SERVICES_DIR = Path(__file__).resolve().parents[1] / "services"


@pytest.fixture()
def client(tmp_path, monkeypatch):
    log_path = tmp_path / "payments.log"
    monkeypatch.setenv("SERVICE_NAME", "payments")
    monkeypatch.setenv("DOWNSTREAM_URL", "")
    monkeypatch.setenv("LOG_PATH", str(log_path))
    monkeypatch.setenv("MALFORMED_RATE", "0")
    monkeypatch.setenv("BASE_ERROR_RATE", "0")
    monkeypatch.syspath_prepend(str(SERVICES_DIR))
    sys.modules.pop("app", None)
    module = importlib.import_module("app")
    with TestClient(module.app) as test_client:
        yield test_client, log_path
    sys.modules.pop("app", None)


def read_lines(path: Path):
    return [json.loads(line) for line in path.read_text().splitlines() if line.strip()]


def test_request_writes_valid_json_log(client):
    test_client, log_path = client
    assert test_client.get("/work").status_code == 200
    rows = read_lines(log_path)
    assert len(rows) == 1
    assert rows[0]["service"] == "payments"
    assert rows[0]["level"] == "INFO"
    assert {"ts", "service", "level", "status", "latency_ms", "trace_id", "msg"} <= rows[0].keys()


def test_chaos_forces_errors(client):
    test_client, log_path = client
    test_client.post("/admin/chaos", params={"error_rate": 1.0})
    assert test_client.get("/work").status_code == 500
    assert read_lines(log_path)[-1]["level"] == "ERROR"


def test_chaos_reset_restores_baseline(client):
    test_client, _ = client
    test_client.post("/admin/chaos", params={"error_rate": 1.0, "extra_latency_ms": 500})
    state = test_client.post("/admin/chaos").json()
    assert state == {"error_rate": 0.0, "extra_latency_ms": 0}
