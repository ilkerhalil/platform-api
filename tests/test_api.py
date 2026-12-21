from __future__ import annotations

import json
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


def test_test_environment_skips_docket_resolve(monkeypatch):
    monkeypatch.setenv("DOCKET_URL", "http://docket.invalid")
    assert api._docket_check("claim-triage", "test") is None


def test_publish_requires_signed_evidence_and_docket(tmp_path, monkeypatch):
    client = _client(tmp_path, monkeypatch)
    res = client.post("/v1/agents/claim-triage/publish", json={"eval_result": {"suite": "claim-triage-v1"}})
    assert res.status_code == 422
    assert res.json()["detail"]["error"] == "eval_evidence_incomplete"
    full = {"suite": "claim-triage-v1", "success_rate": 1.0, "total_cases": 3,
            "dataset_hash": "sha256:" + "a" * 64, "harness_version": "docket-evalkit-0.1.3",
            "started_at": "2026-12-21T08:00:00+00:00", "finished_at": "2026-12-21T08:01:00+00:00",
            "suites": {"regression-core": {"passed": True}}, "attestation": {"signature": "x", "signed_hash": "y"}}
    assert client.post("/v1/agents/claim-triage/publish", json={"eval_result": full}).status_code == 503


def test_publish_flow_creates_validates_and_promotes(tmp_path, monkeypatch):
    client = _client(tmp_path, monkeypatch)

    class Resp:
        def __init__(self, status, body):
            self.status_code = status
            self._body = body
            self.text = json.dumps(body)

        def json(self):
            return self._body

    calls = []
    replies = [
        Resp(404, {"error": "not_found"}),
        Resp(201, {"name": "claim-triage"}),
        Resp(201, {"semver": "1.0.0"}),
        Resp(200, {"semver": "1.0.0", "state": "validated"}),
        Resp(201, {"semver": "1.0.0", "state": "candidate", "promotion_id": 1}),
    ]

    def fake_request(method, path, body=None):
        calls.append((method, path))
        return replies.pop(0)

    monkeypatch.setattr(api, "_docket_request", fake_request)
    full = {"suite": "claim-triage-v1", "success_rate": 1.0, "total_cases": 3,
            "dataset_hash": "sha256:" + "a" * 64, "harness_version": "docket-evalkit-0.1.3",
            "started_at": "2026-12-21T08:00:00+00:00", "finished_at": "2026-12-21T08:01:00+00:00",
            "suites": {"regression-core": {"passed": True}}, "attestation": {"signature": "x", "signed_hash": "y"}}
    out = client.post("/v1/agents/claim-triage/publish", json={"eval_result": full, "promote": True, "env": "pilot"})
    assert out.status_code == 200, out.text
    data = out.json()
    assert data["state"] == "candidate" and data["already_published"] is False
    assert [c[0] for c in calls] == ["GET", "POST", "POST", "POST", "POST"]
    assert calls[-1][1].endswith(":promote")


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
