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
    monkeypatch.delenv("TOKEN_EXCHANGE_KEY", raising=False)
    monkeypatch.delenv("PLATFORM_API_AUDIENCE", raising=False)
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


def test_concurrent_approve_has_single_winner(tmp_path, monkeypatch):
    from concurrent.futures import ThreadPoolExecutor
    import time as _time
    client = _client(tmp_path, monkeypatch)

    class Resp:
        def __init__(self, status, payload):
            self.status_code = status
            self._payload = payload
            self.text = json.dumps(payload)

        def json(self):
            return self._payload

    calls = []

    class SlowClient:
        def __init__(self, *a, **k):
            pass

        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

        def post(self, url, json=None, headers=None):
            calls.append(url)
            _time.sleep(0.15)
            if url.endswith("/v1/approvals"):
                return Resp(201, {"approval_id": "apr_one", "trace_id": json["trace_id"]})
            return Resp(202, {"status": "calisiyor"})

    monkeypatch.setattr(api.httpx, "Client", SlowClient)
    monkeypatch.setattr(api, "_watch_runtime", lambda *a, **k: None)
    created = client.post("/v1/tasks", json={"request_no": "ap-race", "agent": "claim-taksit",
                                             "input": "Bu harcamayı 6 taksite böl"}).json()
    con = api._connect()
    approval = {"decision": "approval_required", "tool": "card.taksitlendir",
                "args": {"harcama": 1000, "taksit": 3}, "args_digest": "sha256:" + "b" * 64}
    con.execute("UPDATE task SET status='onay_bekliyor', approval_json=? WHERE task_id=?",
                (json.dumps(approval), created["task_id"]))
    con.commit()
    con.close()
    url = f"/v1/tasks/{created['task_id']}/approve"
    with ThreadPoolExecutor(max_workers=2) as ex:
        results = list(ex.map(lambda i: client.post(url, json={"approver": f"user{i}"}), range(2)))
    codes = sorted(r.status_code for r in results)
    assert codes == [200, 409], [(r.status_code, r.text) for r in results]
    loser = next(r for r in results if r.status_code == 409)
    assert loser.json()["detail"]["error"] == "approval_in_progress"
    assert sum(u.endswith("/v1/approvals") for u in calls) == 1
    assert sum(u.endswith("/resume") for u in calls) == 1
    final = client.get(f"/v1/tasks/{created['task_id']}").json()
    assert final["status"] == "calisiyor"


def test_draft_and_propose_flow(tmp_path, monkeypatch):
    import shutil as _shutil
    from pathlib import Path
    client = _client(tmp_path, monkeypatch)
    dst = tmp_path / "agent-catalog"
    _shutil.copytree(Path(__file__).resolve().parents[2] / "agent-catalog", dst, ignore=_shutil.ignore_patterns(".git", "__pycache__"))
    monkeypatch.setenv("CATALOG_DIR", str(dst))
    saved = client.post("/v1/agents/claim-triage/draft", json={"prompt": "Kısa ve kanıtlı yanıt ver."}).json()
    assert saved["changed"] == ["prompt.md"] and saved["package_digest"].startswith("sha256:")
    conflict = client.post("/v1/agents/claim-triage/draft", json={"prompt": "başka", "expected_digest": "sha256:" + "0" * 64})
    assert conflict.status_code == 409 and conflict.json()["detail"]["error"] == "digest_conflict"
    refreshed = client.post("/v1/agents/claim-triage/draft",
                            json={"prompt": "Kısa ve kanıtlı yanıt ver.", "expected_digest": saved["package_digest"]})
    assert refreshed.status_code == 200 and refreshed.json()["changed"] == ["prompt.md"]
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
    main_branch = subprocess.run(["git", "-C", str(dst), "rev-parse", "--abbrev-ref", "HEAD"], capture_output=True, text=True).stdout.strip()
    client.post("/v1/agents/claim-triage/draft", json={"skill_content": "yeni kural"})
    proposed = client.post("/v1/agents/claim-triage/propose", json={"branch": "feat/triage", "title": "Update triage"})
    assert proposed.status_code == 201, proposed.text
    assert proposed.json()["branch"] == "feat/triage" and len(proposed.json()["commit"]) == 40
    assert proposed.json()["pr"] is None  # GitHub env absent -> local branch/commit only
    assert subprocess.run(["git", "-C", str(dst), "rev-parse", "--abbrev-ref", "HEAD"], capture_output=True, text=True).stdout.strip() == main_branch
    assert subprocess.run(["git", "-C", str(dst), "rev-parse", "feat/triage"], capture_output=True, text=True).stdout.strip() == proposed.json()["commit"]
    content = subprocess.run(["git", "-C", str(dst), "show", "feat/triage:agents/claim-triage/skills/claim-read/SKILL.md"],
                             capture_output=True, text=True).stdout
    assert "yeni kural" in content
    assert len([line for line in subprocess.run(["git", "-C", str(dst), "worktree", "list", "--porcelain"],
                                                capture_output=True, text=True).stdout.splitlines() if line.startswith("worktree ")]) == 1


def test_package_read_is_team_scoped(tmp_path, monkeypatch):
    client = _client(tmp_path, monkeypatch)
    res = client.get("/v1/agents/claim-triage/package")
    assert res.status_code == 200
    body = res.json()
    assert body["agent"] == "claim-triage" and "prompt" in body and body["skills"][0]["body"]
    assert body["package_digest"] == api.load_package(api._catalog_dir(), "claim-triage")["package_digest"]
    assert client.get("/v1/agents/yok/package").status_code == 404
    monkeypatch.setenv("PLATFORM_API_TOKENS", json.dumps({"tok-b": {"team": "claims-b"}}))
    denied = client.get("/v1/agents/claim-triage/package", headers={"Authorization": "Bearer tok-b"})
    assert denied.status_code == 403 and denied.json()["detail"]["error"] == "team_scope_denied"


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


def test_exchanged_jwt_is_accepted_as_bearer_and_scoped(tmp_path, monkeypatch):
    client = _client(tmp_path, monkeypatch)
    monkeypatch.setenv("PLATFORM_API_TOKENS", json.dumps({"tok-a": {"team": "claims-a"}}))
    monkeypatch.setenv("TOKEN_EXCHANGE_KEY", "exchange-secret")

    def exchange(audience="platform-api", scope="tasks:create", agent="claim-triage"):
        res = client.post("/v1/tokens/exchange", json={
            "subject_token": "tok-a", "audience": audience, "scope": scope, "agent": agent,
        })
        assert res.status_code == 200, res.text
        return res.json()["access_token"]

    token = exchange()
    headers = {"Authorization": f"Bearer {token}"}
    created = client.post("/v1/tasks", json={"request_no": "jwt-1", "agent": "claim-triage",
                                             "input": "ekstre borcu", "caller": {"type": "employee", "id": "spoof"}},
                          headers=headers)
    assert created.status_code == 201, created.text
    assert created.json()["team"] == "claims-a"
    assert created.json()["caller"] == {"type": "on_behalf", "id": "team:claims-a",
                                        "act": {"sub": "platform-api"}, "agent": "claim-triage"}
    assert client.get("/v1/tasks", headers=headers).json()["total"] == 1
    assert client.post("/v1/tasks", json={"request_no": "jwt-2", "agent": "claim-taksit", "input": "x"},
                       headers=headers).status_code == 403
    no_scope = exchange(scope="tools:call")
    denied_scope = client.post("/v1/tasks", json={"request_no": "jwt-3", "agent": "claim-triage", "input": "x"},
                               headers={"Authorization": f"Bearer {no_scope}"})
    assert denied_scope.status_code == 403 and denied_scope.json()["detail"]["error"] == "insufficient_scope"
    wrong_aud = exchange(audience="agent-gateway")
    assert client.post("/v1/tasks", json={"request_no": "jwt-4", "agent": "claim-triage", "input": "x"},
                       headers={"Authorization": f"Bearer {wrong_aud}"}).status_code == 401
    expired = api._jwt_sign({"iss": "platform-api", "sub": "team:claims-a", "aud": "platform-api",
                             "team": "claims-a", "scope": "tasks:create", "exp": int(__import__("time").time()) - 5},
                            "exchange-secret")
    assert client.post("/v1/tasks", json={"request_no": "jwt-5", "agent": "claim-triage", "input": "x"},
                       headers={"Authorization": f"Bearer {expired}"}).status_code == 401
    # static service tokens keep working alongside JWT bearer support
    assert client.get("/v1/tasks", headers={"Authorization": "Bearer tok-a"}).json()["total"] == 1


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
    pending = client.post("/v1/agents/claim-triage/publish", json={"eval_result": full})
    assert pending.status_code == 202 and pending.json()["status"] == "onay_bekliyor"
    pid = pending.json()["promotion_id"]
    denied = client.post(f"/v1/promotions/{pid}/approve", json={"approver": "risk-approver"})
    assert denied.status_code == 503 and denied.json()["detail"]["error"] == "docket_not_configured"
    still = client.get(f"/v1/promotions/{pid}").json()
    assert still["status"] == "onay_bekliyor" and still["approver"] is None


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
    pending = client.post("/v1/agents/claim-triage/publish", json={"eval_result": full, "promote": True, "env": "pilot"})
    assert pending.status_code == 202, pending.text
    assert pending.json()["status"] == "onay_bekliyor" and pending.json()["promotion_id"].startswith("prm_")
    assert calls == []  # no docket mutation before a human approves
    pid = pending.json()["promotion_id"]
    out = client.post(f"/v1/promotions/{pid}/approve", json={"approver": "risk-approver"})
    assert out.status_code == 200, out.text
    data = out.json()
    assert data["state"] == "candidate" and data["already_published"] is False
    assert data["promotion_id"] == pid and data["approval_status"] == "onaylandi"
    assert [c[0] for c in calls] == ["GET", "POST", "POST", "POST", "POST"]
    assert calls[-1][1].endswith(":promote")
    listed = client.get("/v1/promotions?status=onaylandi").json()
    assert listed["total"] == 1 and listed["promotions"][0]["approver"] == "risk-approver"


def test_promotion_reject_and_team_scope(tmp_path, monkeypatch):
    client = _client(tmp_path, monkeypatch)
    pkg_digest = api.load_package(api._catalog_dir(), "claim-triage")["package_digest"]
    full = {"suite": "claim-triage-v1", "success_rate": 1.0, "total_cases": 3,
            "package_digest": pkg_digest,
            "dataset_hash": "sha256:" + "a" * 64, "harness_version": "docket-evalkit-0.1.4",
            "started_at": "2026-12-21T08:00:00+00:00", "finished_at": "2026-12-21T08:01:00+00:00",
            "suites": {"regression-core": {"passed": True}}, "attestation": {"signature": "x", "signed_hash": "y"}}
    monkeypatch.setenv("PLATFORM_API_TOKENS", json.dumps({"tok-owner": {"team": "claims-team"}, "tok-other": {"team": "claims-b"}}))
    headers = {"Authorization": "Bearer tok-owner"}
    pending = client.post("/v1/agents/claim-triage/publish", json={"eval_result": full, "requested_by": "editor-1"},
                          headers=headers)
    assert pending.status_code == 202
    pid = pending.json()["promotion_id"]
    assert pending.json()["requested_by"] == "editor-1"
    again = client.post("/v1/agents/claim-triage/publish", json={"eval_result": full}, headers=headers)
    assert again.status_code == 202 and again.json()["promotion_id"] == pid  # no duplicate pending request
    assert client.get("/v1/promotions", headers={"Authorization": "Bearer tok-other"}).json()["total"] == 0
    assert client.get(f"/v1/promotions/{pid}", headers={"Authorization": "Bearer tok-other"}).status_code == 403
    assert client.post(f"/v1/promotions/{pid}/reject", json={"approver": "x"},
                       headers={"Authorization": "Bearer tok-other"}).status_code == 403
    rejected = client.post(f"/v1/promotions/{pid}/reject", json={"approver": "risk-approver", "reason": "risk"},
                           headers=headers)
    assert rejected.status_code == 200 and rejected.json()["status"] == "reddedildi"
    assert client.post(f"/v1/promotions/{pid}/approve", json={"approver": "risk-approver"},
                       headers=headers).status_code == 409
    assert client.get("/v1/promotions?status=onay_bekliyor", headers=headers).json()["total"] == 0


def test_promotion_blocks_when_package_changed_after_request(tmp_path, monkeypatch):
    import shutil as _shutil
    from pathlib import Path
    client = _client(tmp_path, monkeypatch)
    dst = tmp_path / "agent-catalog"
    _shutil.copytree(Path(__file__).resolve().parents[2] / "agent-catalog", dst,
                     ignore=_shutil.ignore_patterns(".git", "__pycache__"))
    monkeypatch.setenv("CATALOG_DIR", str(dst))
    pkg_digest = api.load_package(api._catalog_dir(), "claim-triage")["package_digest"]
    full = {"suite": "claim-triage-v1", "success_rate": 1.0, "total_cases": 3,
            "package_digest": pkg_digest,
            "dataset_hash": "sha256:" + "a" * 64, "harness_version": "docket-evalkit-0.1.4",
            "started_at": "2026-12-21T08:00:00+00:00", "finished_at": "2026-12-21T08:01:00+00:00",
            "suites": {"regression-core": {"passed": True}}, "attestation": {"signature": "x", "signed_hash": "y"}}
    pid = client.post("/v1/agents/claim-triage/publish", json={"eval_result": full}).json()["promotion_id"]
    assert client.post("/v1/agents/claim-triage/draft", json={"prompt": "değişti"}).status_code == 200
    blocked = client.post(f"/v1/promotions/{pid}/approve", json={"approver": "risk-approver"})
    assert blocked.status_code == 409 and blocked.json()["detail"]["error"] == "package_changed"
    assert client.get(f"/v1/promotions/{pid}").json()["status"] == "onay_bekliyor"


def test_flow_runs_steps_and_failure_branch(tmp_path, monkeypatch):
    import shutil as _shutil
    import time as _time
    from pathlib import Path
    client = _client(tmp_path, monkeypatch)

    def fake_worker(task_id, trace_id, payload):
        text = payload.get("input", "")
        if "fail-marker" in text:
            api._update(task_id, status="basarisiz", error="patladi", steps=1)
        else:
            api._update(task_id, status="tamamlandi", result="yanit:" + text, steps=1)

    monkeypatch.setattr(api, "_run_worker", fake_worker)

    flows = client.get("/v1/flows")
    assert flows.status_code == 200 and flows.json()["total"] == 2
    assert [f["name"] for f in flows.json()["flows"]] == ["claim-flow", "claim-parallel-flow"]

    started = client.post("/v1/flows/claim-flow/run", json={"request_no": "flow-1", "input": "ekstre borcu?"})
    assert started.status_code == 202, started.text
    flow_id = started.json()["task_id"]
    assert started.json()["flow_name"] == "claim-flow"
    for _ in range(100):
        task = client.get(f"/v1/tasks/{flow_id}").json()
        if task["status"] in {"tamamlandi", "basarisiz", "iptal_edildi"}:
            break
        _time.sleep(0.05)
    assert task["status"] == "tamamlandi" and task["steps"] == 2
    assert [s["id"] for s in task["flow_steps"]] == ["triage", "taksit"]
    assert all(s["status"] == "tamamlandi" for s in task["flow_steps"])
    assert task["result"].startswith("yanit:Ekstre borcunu")
    replay = client.post("/v1/flows/claim-flow/run", json={"request_no": "flow-1", "input": "x"})
    assert replay.status_code == 200 and replay.json()["replayed"] is True
    children = [t for t in client.get("/v1/tasks?limit=50").json()["tasks"] if t["parent_trace_id"] == task["trace_id"]]
    assert sorted(c["agent"] for c in children) == ["claim-taksit", "claim-triage"]

    # on_failure branch recovers when the first step fails
    dst = tmp_path / "agent-catalog"
    _shutil.copytree(Path(__file__).resolve().parents[2] / "agent-catalog", dst,
                     ignore=_shutil.ignore_patterns(".git", "__pycache__"))
    monkeypatch.setenv("CATALOG_DIR", str(dst))
    (dst / "agents" / "claim-triage" / "flow.yaml").write_text(
        "name: recovery-flow\nmax_steps: 3\nsteps:\n"
        "  - id: first\n    agent: claim-triage\n    input: \"{{input}}\"\n    on_failure: fallback\n    on_success: end\n"
        "  - id: fallback\n    agent: claim-triage\n    input: \"fallback {{prev}}\"\n    on_success: end\n"
        "    on_failure: end\n", encoding="utf-8")
    rec = client.post("/v1/flows/recovery-flow/run", json={"request_no": "flow-2", "input": "fail-marker"})
    assert rec.status_code == 202, rec.text
    rec_id = rec.json()["task_id"]
    for _ in range(100):
        rec_task = client.get(f"/v1/tasks/{rec_id}").json()
        if rec_task["status"] in {"tamamlandi", "basarisiz", "iptal_edildi"}:
            break
        _time.sleep(0.05)
    assert rec_task["status"] == "tamamlandi"
    assert [(s["id"], s["status"]) for s in rec_task["flow_steps"]] == [("first", "basarisiz"), ("fallback", "tamamlandi")]

    # cycle and unknown flow are rejected
    (dst / "agents" / "claim-taksit" / "flow.yaml").write_text(
        "name: bad-cycle\nsteps:\n  - id: a\n    agent: claim-triage\n    on_success: b\n"
        "  - id: b\n    agent: claim-triage\n    on_success: a\n", encoding="utf-8")
    assert client.post("/v1/flows/bad-cycle/run", json={"request_no": "flow-3", "input": "x"}).status_code == 404
    assert client.post("/v1/flows/yok/run", json={"request_no": "flow-4", "input": "x"}).status_code == 404


def test_session_id_is_passed_to_runtime_and_flow_children(tmp_path, monkeypatch):
    import time as _time
    client = _client(tmp_path, monkeypatch)
    captured = []

    def fake_worker(task_id, trace_id, payload):
        captured.append(payload.get("session_id"))
        api._update(task_id, status="tamamlandi", result="ok", steps=1)

    monkeypatch.setattr(api, "_run_worker", fake_worker)
    res = client.post("/v1/tasks", json={
        "request_no": "sess-task", "agent": "claim-triage", "input": "ekstre",
        "session_id": "sess-1"})
    assert res.status_code == 201 and res.json()["session_id"] == "sess-1"
    for _ in range(100):
        if client.get(f"/v1/tasks/{res.json()['task_id']}").json()["status"] == "tamamlandi":
            break
        _time.sleep(0.02)
    assert captured == ["sess-1"]

    started = client.post("/v1/flows/claim-flow/run", json={
        "request_no": "sess-flow", "input": "ekstre", "session_id": "flow-sess"})
    assert started.status_code == 202 and started.json()["session_id"] == "flow-sess"
    for _ in range(200):
        task = client.get(f"/v1/tasks/{started.json()['task_id']}").json()
        if task["status"] == "tamamlandi":
            break
        _time.sleep(0.02)
    assert task["status"] == "tamamlandi" and captured[1:] == ["flow-sess", "flow-sess"]


def test_parallel_flow_runs_branches_concurrently(tmp_path, monkeypatch):
    import threading as _threading
    import time as _time
    client = _client(tmp_path, monkeypatch)
    monkeypatch.setenv("QUEUE_CONCURRENCY", "4")
    stats = {"active": 0, "max": 0}
    lock = _threading.Lock()

    def fake_worker(task_id, trace_id, payload):
        with lock:
            stats["active"] += 1
            stats["max"] = max(stats["max"], stats["active"])
        api._update(task_id, status="calisiyor")
        _time.sleep(0.15)
        api._update(task_id, status="tamamlandi", result="R:" + payload.get("input", ""), steps=1)
        with lock:
            stats["active"] -= 1

    monkeypatch.setattr(api, "_run_worker", fake_worker)
    started = client.post("/v1/flows/claim-parallel-flow/run", json={
        "request_no": "par-1", "input": "ekstre borcu?"})
    assert started.status_code == 202, started.text
    flow_id = started.json()["task_id"]
    for _ in range(200):
        task = client.get(f"/v1/tasks/{flow_id}").json()
        if task["status"] in {"tamamlandi", "basarisiz", "iptal_edildi"}:
            break
        _time.sleep(0.05)
    assert task["status"] == "tamamlandi", task
    assert [(s["id"], s["status"]) for s in task["flow_steps"]] == [
        ("triage", "tamamlandi"), ("taksit", "tamamlandi"), ("merge", "tamamlandi")]
    assert stats["max"] >= 2, stats  # the two fan-out branches overlapped
    merge = task["flow_steps"][2]
    assert "R:ekstre borcu?" in (merge["result"] or "")


def test_queue_concurrency_fifo_and_cancel(tmp_path, monkeypatch):
    import threading as _threading
    import time as _time
    client = _client(tmp_path, monkeypatch)
    monkeypatch.setenv("QUEUE_CONCURRENCY", "1")
    for _ in range(100):
        q0 = client.get("/v1/queue").json()
        if q0["active"] == 0 and q0["queued"] == 0:
            break
        _time.sleep(0.02)
    started, release = _threading.Event(), _threading.Event()
    order: list[str] = []

    def fake_worker(task_id, trace_id, payload):
        order.append(payload["request_id"])
        if payload["request_id"] == "q-1":
            api._update(task_id, status="calisiyor")
            started.set()
            release.wait(5)
        api._update(task_id, status="tamamlandi", result="ok", steps=1)

    monkeypatch.setattr(api, "_run_worker", fake_worker)
    ids = {}
    for req in ("q-1", "q-2", "q-3"):
        res = client.post("/v1/tasks", json={"request_no": req, "agent": "claim-triage", "input": "ekstre"})
        assert res.status_code == 201
        ids[req] = res.json()["task_id"]
    assert started.wait(2)
    queued = None
    for _ in range(100):
        queued = client.get("/v1/queue").json()
        if queued["active"] == 1 and len(queued["tasks"]) == 2:
            break
        _time.sleep(0.02)
    assert queued["concurrency"] == 1 and queued["active"] == 1 and queued["queued"] == 2
    assert [(t["request_no"], t["position"]) for t in queued["tasks"]] == [("q-2", 1), ("q-3", 2)]
    assert client.get(f"/v1/tasks/{ids['q-3']}").json()["status"] == "sirada"
    cancelled = client.post(f"/v1/tasks/{ids['q-3']}/cancel")
    assert cancelled.status_code == 200 and cancelled.json()["status"] == "iptal_edildi"
    release.set()
    for _ in range(100):
        if (client.get(f"/v1/tasks/{ids['q-1']}").json()["status"] == "tamamlandi"
                and client.get(f"/v1/tasks/{ids['q-2']}").json()["status"] == "tamamlandi"
                and client.get("/v1/queue").json()["active"] == 0):
            break
        _time.sleep(0.02)
    assert order == ["q-1", "q-2"]  # FIFO, canceled queued task never started
    assert client.get(f"/v1/tasks/{ids['q-3']}").json()["status"] == "iptal_edildi"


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
