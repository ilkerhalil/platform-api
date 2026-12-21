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
    monkeypatch.delenv("PLATFORM_API_TOKENS", raising=False)
    monkeypatch.delenv("TEAM_QUOTAS", raising=False)
    monkeypatch.delenv("WEBHOOK_SECRET", raising=False)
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


def test_team_boundary_and_quota(tmp_path, monkeypatch):
    client = _client(tmp_path, monkeypatch)
    monkeypatch.setenv("PLATFORM_API_TOKENS", json.dumps({"tok-a": {"team": "claims-a"}, "tok-b": {"team": "claims-b"}}))
    monkeypatch.setenv("TEAM_QUOTAS", json.dumps({"claims-a": 1}))
    ha, hb = {"Authorization": "Bearer tok-a"}, {"Authorization": "Bearer tok-b"}
    assert client.get("/v1/tasks").status_code == 401
    first = client.post("/v1/tasks", json={"request_no": "a1", "agent": "claim-triage", "input": "ekstre borcu"},
                        headers=ha)
    assert first.status_code == 201 and first.json()["team"] == "claims-a"
    limited = client.post("/v1/tasks", json={"request_no": "a2", "agent": "claim-triage", "input": "ekstre borcu"},
                          headers=ha)
    assert limited.status_code == 429 and limited.json()["detail"]["error"] == "team_quota_exceeded"
    # same request_no from another team is a conflict, not a data leak
    assert client.post("/v1/tasks", json={"request_no": "a1", "agent": "claim-triage", "input": "x"},
                       headers=hb).status_code == 409
    assert client.get("/v1/tasks", headers=hb).json()["total"] == 0
    assert client.get(f"/v1/tasks/{first.json()['task_id']}", headers=hb).status_code == 404
    other = client.post("/v1/tasks", json={"request_no": "b1", "agent": "claim-triage", "input": "ekstre borcu"},
                        headers=hb)
    assert other.status_code == 201 and other.json()["team"] == "claims-b"
    assert client.get("/v1/tasks", headers=hb).json()["total"] == 1
    fleet_a = client.get("/v1/fleet", headers=ha).json()
    assert fleet_a["total_tasks"] == 1 and fleet_a["counts"] == {"sirada": 1}
    assert client.get("/v1/fleet", headers=hb).json()["counts"] == {"sirada": 1}


def test_webhook_hmac_and_idempotency(tmp_path, monkeypatch):
    client = _client(tmp_path, monkeypatch)
    body = json.dumps({"agent": "claim-triage", "input": "Kartımın ekstre borcu ne kadar?",
                       "caller": {"type": "system", "id": "jira"}}).encode()
    assert client.post("/v1/webhooks/github", content=body).status_code == 503
    monkeypatch.setenv("WEBHOOK_SECRET", "whsec-test")
    assert client.post("/v1/webhooks/github", content=body, headers={"X-Hub-Signature-256": "sha256:bad"}).status_code == 401
    sig = "sha256=" + __import__("hmac").new(b"whsec-test", body, __import__("hashlib").sha256).hexdigest()
    headers = {"X-Hub-Signature-256": sig, "X-GitHub-Delivery": "del-1"}
    first = client.post("/v1/webhooks/github", content=body, headers=headers)
    assert first.status_code == 202, first.text
    assert first.json()["team"] == "webhook" and first.json()["request_no"] == "del-1"
    replay = client.post("/v1/webhooks/github", content=body, headers=headers)
    assert replay.status_code == 200 and replay.json()["replayed"] is True
    assert client.get("/v1/tasks").json()["total"] == 1


def test_approve_resumes_and_deny_marks_rejected(tmp_path, monkeypatch):
    client = _client(tmp_path, monkeypatch)

    class Resp:
        def __init__(self, status, payload):
            self.status_code = status
            self._payload = payload
            self.text = json.dumps(payload)

        def json(self):
            return self._payload

    calls = []

    class FakeClient:
        def __init__(self, *a, **k):
            pass

        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

        def post(self, url, json=None, headers=None):
            calls.append((url, json, headers))
            if url.endswith("/v1/approvals"):
                return Resp(201, {"approval_id": "apr_1", "trace_id": json["trace_id"]})
            if url.endswith("/resume"):
                return Resp(202, {"status": "calisiyor"})
            return Resp(200, {})

    monkeypatch.setattr(api.httpx, "Client", FakeClient)
    monkeypatch.setattr(api, "_watch_runtime", lambda *a, **k: None)

    def make_waiting(request_no: str) -> str:
        created = client.post("/v1/tasks", json={"request_no": request_no, "agent": "claim-taksit",
                                                  "input": "Bu harcamayı 6 taksite böl"}).json()
        con = api._connect()
        approval = {"decision": "approval_required", "rule": "2", "message": "oniz", "tool": "card.taksitlendir",
                    "args": {"harcama": 12000, "taksit": 6}, "args_digest": "sha256:" + "a" * 64}
        con.execute("UPDATE task SET status='onay_bekliyor', approval_json=? WHERE task_id=?",
                    (json.dumps(approval), created["task_id"]))
        con.commit()
        con.close()
        return created["task_id"]

    task_id = make_waiting("ap-1")
    res = client.post(f"/v1/tasks/{task_id}/approve", json={"approver": "ayse"})
    assert res.status_code == 200, res.text
    data = res.json()
    assert data["status"] == "calisiyor" and data["approval"]["approved_by"] == "ayse"
    assert calls[0][0].endswith("/v1/approvals") and calls[0][1]["args"] == {"harcama": 12000, "taksit": 6}
    assert calls[1][0].endswith("/resume") and calls[1][1] == {"approval_id": "apr_1"}

    other = make_waiting("ap-2")
    denied = client.post(f"/v1/tasks/{other}/deny", json={"approver": "ayse", "reason": "rizam yok"})
    assert denied.status_code == 200
    assert denied.json()["status"] == "reddedildi"
    assert denied.json()["error"].startswith("approval_denied")


def test_draft_and_propose_flow(tmp_path, monkeypatch):
    import shutil as _shutil
    from pathlib import Path
    client = _client(tmp_path, monkeypatch)
    dst = tmp_path / "agent-catalog"
    _shutil.copytree(Path(__file__).resolve().parents[2] / "agent-catalog", dst, ignore=_shutil.ignore_patterns(".git", "__pycache__"))
    monkeypatch.setenv("CATALOG_DIR", str(dst))
    saved = client.post("/v1/agents/claim-triage/draft", json={"prompt": "Kısa ve kanıtlı yanıt ver."}).json()
    assert saved["changed"] == ["prompt.md"] and saved["package_digest"].startswith("sha256:")
    assert client.post("/v1/agents/claim-triage/propose", json={"branch": "bad..branch", "title": "x"}).status_code == 422
    assert client.post("/v1/agents/claim-triage/propose", json={"branch": "--detach", "title": "x"}).status_code == 422
    # another team cannot publish this owner's package
    monkeypatch.setenv("PLATFORM_API_TOKENS", json.dumps({"tok-a": {"team": "claims-a"}, "tok-b": {"team": "claims-b"}}))
    other = client.post("/v1/agents/claim-triage/publish", json={"eval_result": {}}, headers={"Authorization": "Bearer tok-b"})
    assert other.status_code == 403 and other.json()["detail"]["error"] == "team_scope_denied"
    monkeypatch.delenv("PLATFORM_API_TOKENS", raising=False)
    # no git repo yet -> explicit 409, then a temp git init makes the local PR flow work
    assert client.post("/v1/agents/claim-triage/propose", json={"branch": "feat/triage", "title": "t"}).status_code == 409
    import subprocess
    subprocess.run(["git", "-C", str(dst), "init", "-q"], check=True)
    subprocess.run(["git", "-C", str(dst), "add", "-A"], check=True)
    subprocess.run(["git", "-C", str(dst), "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-q", "-m", "base"], check=True)
    client.post("/v1/agents/claim-triage/draft", json={"skill_content": "yeni kural"})
    proposed = client.post("/v1/agents/claim-triage/propose", json={"branch": "feat/triage", "title": "Update triage"})
    assert proposed.status_code == 201, proposed.text
    assert proposed.json()["branch"] == "feat/triage" and len(proposed.json()["commit"]) == 40
    assert proposed.json()["pr"] is None  # GitHub env absent -> local branch/commit only


def test_self_service_eval_endpoint(tmp_path, monkeypatch):
    import platform_api.app as api
    client = _client(tmp_path, monkeypatch)
    monkeypatch.delenv("EVAL_SIGN_KEY", raising=False)
    monkeypatch.delenv("REGISTRY_EVAL_KEY", raising=False)
    assert client.post("/v1/agents/claim-triage/eval", json={}).status_code == 503
    seen = {}

    def fake_eval(package, agent, request, harness_version):
        seen["digest"] = package["package_digest"]
        return {"suite": "claim-triage-v1", "success_rate": 1.0, "total_cases": 3, "package_digest": package["package_digest"]}

    monkeypatch.setattr(api, "_execute_eval", fake_eval)
    res = client.post("/v1/agents/claim-triage/eval", json={})
    assert res.status_code == 200
    body = res.json()
    assert body["eval_result"]["success_rate"] == 1.0 and body["package_digest"] == seen["digest"]
    assert client.post("/v1/agents/yok-boyle-bir-ajan/eval", json={}).status_code == 404


def test_rfc8693_token_exchange_and_verify(tmp_path, monkeypatch):
    client = _client(tmp_path, monkeypatch)
    monkeypatch.setenv("PLATFORM_API_TOKENS", json.dumps({"tok-a": {"team": "claims-a"}}))
    assert client.post("/v1/tokens/exchange", json={"subject_token": "tok-a", "audience": "agent-gateway"}).status_code == 503
    monkeypatch.setenv("TOKEN_EXCHANGE_KEY", "exchange-secret")
    bad = client.post("/v1/tokens/exchange", json={"subject_token": "nope", "audience": "agent-gateway"})
    assert bad.status_code == 401
    res = client.post("/v1/tokens/exchange", json={"subject_token": "tok-a", "audience": "agent-gateway",
                                                  "scope": "tools:call", "agent": "claim-triage"})
    assert res.status_code == 200
    token = res.json()["access_token"]
    assert res.json()["expires_in"] == 300 and token.count(".") == 2
    claims = client.post("/v1/tokens/verify", json={"token": token}, headers={"Authorization": "Bearer tok-a"}).json()["claims"]
    assert claims["team"] == "claims-a" and claims["aud"] == "agent-gateway" and claims["agent"] == "claim-triage"
    assert claims["act"] == {"sub": "platform-api"}


def test_a2a_cycle_and_depth_are_rejected(tmp_path, monkeypatch):
    client = _client(tmp_path, monkeypatch)
    cyc = client.post("/v1/tasks", json={"request_no": "cyc-1", "agent": "claim-coordinator", "input": "x",
                                        "chain": ["claim-triage", "claim-coordinator"]})
    assert cyc.status_code == 409 and cyc.json()["detail"]["error"] == "a2a_cycle"
    deep = client.post("/v1/tasks", json={"request_no": "deep-1", "agent": "claim-coordinator", "input": "x",
                                          "chain": ["a", "b", "c", "d"]})
    assert deep.status_code == 409 and deep.json()["detail"]["error"] == "a2a_depth_exceeded"


def test_test_environment_skips_docket_resolve(monkeypatch):
    monkeypatch.setenv("DOCKET_URL", "http://docket.invalid")
    assert api._docket_check("claim-triage", "test") is None


def test_publish_requires_signed_evidence_and_docket(tmp_path, monkeypatch):
    client = _client(tmp_path, monkeypatch)
    pkg_digest = api.load_package(api._catalog_dir(), "claim-triage")["package_digest"]
    res = client.post("/v1/agents/claim-triage/publish", json={"eval_result": {"suite": "claim-triage-v1"}})
    assert res.status_code == 422
    assert res.json()["detail"]["error"] == "eval_evidence_incomplete"
    full = {"suite": "claim-triage-v1", "success_rate": 1.0, "total_cases": 3,
            "package_digest": pkg_digest,
            "dataset_hash": "sha256:" + "a" * 64, "harness_version": "docket-evalkit-0.1.4",
            "started_at": "2026-12-21T08:00:00+00:00", "finished_at": "2026-12-21T08:01:00+00:00",
            "suites": {"regression-core": {"passed": True}}, "attestation": {"signature": "x", "signed_hash": "y"}}
    assert client.post("/v1/agents/claim-triage/publish", json={"eval_result": full}).status_code == 503


def test_publish_flow_creates_validates_and_promotes(tmp_path, monkeypatch):
    client = _client(tmp_path, monkeypatch)
    pkg_digest = api.load_package(api._catalog_dir(), "claim-triage")["package_digest"]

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
            "package_digest": pkg_digest,
            "dataset_hash": "sha256:" + "a" * 64, "harness_version": "docket-evalkit-0.1.4",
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
