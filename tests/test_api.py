from __future__ import annotations

from pathlib import Path

from fastapi.testclient import TestClient

import platform_api.app as api

ROOT = Path(__file__).resolve().parents[1]


def _client(tmp_path, monkeypatch):
    monkeypatch.setenv("PLATFORM_API_DB", str(tmp_path / "api.db"))
    monkeypatch.setenv("CATALOG_DIR", str(ROOT.parent / "agent-catalog"))
    monkeypatch.delenv("PLATFORM_API_TOKEN", raising=False)
    monkeypatch.delenv("DOCKET_URL", raising=False)
    monkeypatch.setattr(api, "_run_worker", lambda *a, **k: None)
    return TestClient(api.app)


def test_idempotent_invoke_status_and_list(tmp_path, monkeypatch):
    client = _client(tmp_path, monkeypatch)
    body = {"request_no": "req-1", "agent": "claim-triage", "input": "Kartımın ekstre borcu ne kadar?",
            "caller": {"type": "employee", "id": "ayse"}}
    first = client.post("/v1/tasks", json=body)
    assert first.status_code == 201
    task = first.json()
    assert task["status"] == "sirada" and task["replayed"] is False
    assert task["package_digest"].startswith("sha256:")
    assert task["a2a_state"] == "SUBMITTED"

    second = client.post("/v1/tasks", json=body)
    assert second.status_code == 200
    assert second.json()["task_id"] == task["task_id"]
    assert second.json()["replayed"] is True
    assert client.get("/v1/tasks").json()["total"] == 1
    assert client.get(f"/v1/tasks/{task['task_id']}").json()["request_no"] == "req-1"


def test_unknown_agent_404_and_cancel_marks_task(tmp_path, monkeypatch):
    client = _client(tmp_path, monkeypatch)
    missing = client.post("/v1/tasks", json={"request_no": "r2", "agent": "yok", "input": "x"})
    assert missing.status_code == 404

    created = client.post("/v1/tasks", json={"request_no": "r3", "agent": "claim-triage", "input": "merhaba"}).json()
    cancelled = client.post(f"/v1/tasks/{created['task_id']}/cancel")
    assert cancelled.status_code == 200
    assert cancelled.json()["status"] == "iptal_edildi"
    assert cancelled.json()["a2a_state"] == "CANCELED"


def test_optional_token_gate(tmp_path, monkeypatch):
    client = _client(tmp_path, monkeypatch)
    monkeypatch.setenv("PLATFORM_API_TOKEN", "secret-token")
    body = {"request_no": "r4", "agent": "claim-triage", "input": "merhaba"}
    assert client.post("/v1/tasks", json=body).status_code == 401
    ok = client.post("/v1/tasks", json=body, headers={"Authorization": "Bearer secret-token"})
    assert ok.status_code == 201
