"""platform-api stage 1: invoke one agent, ask status, cancel.

A task row owns a trace_id (takip_no).  Same `request_no` twice returns the
same task and never starts a second run.  The worker calls agent-runtime; the
runtime in turn talks only to agent-gateway.  The console calls this API only.
"""

from __future__ import annotations

import hashlib
import hmac
import json
import os
import sqlite3
import threading
import time
import uuid
from typing import Any

import httpx
from fastapi import FastAPI, HTTPException, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

from agent_catalog.evals import docket_manifest
from agent_catalog.package import PackageError, load_package

app = FastAPI(title="platform-api", version="0.1.0")
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

A2A_STATE = {
    "sirada": "SUBMITTED",
    "calisiyor": "WORKING",
    "onay_bekliyor": "WORKING",
    "tamamlandi": "COMPLETED",
    "insana_aktarildi": "INPUT_REQUIRED",
    "iptal_edildi": "CANCELED",
    "reddedildi": "CANCELED",
    "durduruldu": "FAILED",
    "basarisiz": "FAILED",
}
TERMINAL = {"tamamlandi", "basarisiz", "durduruldu", "iptal_edildi", "reddedildi", "onay_bekliyor"}
ACTIVE = {"sirada", "calisiyor"}


def _db_path() -> str:
    return os.environ.get("PLATFORM_API_DB", str(os.path.join(os.getcwd(), "platform-api.db")))


def _connect() -> sqlite3.Connection:
    con = sqlite3.connect(_db_path(), timeout=10)
    con.row_factory = sqlite3.Row
    con.executescript(
        """
        CREATE TABLE IF NOT EXISTS task (
            task_id TEXT PRIMARY KEY,
            trace_id TEXT NOT NULL UNIQUE,
            request_no TEXT NOT NULL UNIQUE,
            agent TEXT NOT NULL,
            version TEXT NOT NULL,
            package_digest TEXT NOT NULL,
            input TEXT NOT NULL,
            caller_json TEXT NOT NULL,
            environment TEXT NOT NULL,
            pilot_group TEXT,
            status TEXT NOT NULL,
            result TEXT,
            error TEXT,
            steps INTEGER NOT NULL DEFAULT 0,
            approval_json TEXT,
            cost_usd REAL NOT NULL DEFAULT 0,
            created_at REAL NOT NULL,
            updated_at REAL NOT NULL,
            team TEXT
        );
        """
    )
    columns = [r[1] for r in con.execute("PRAGMA table_info(task)").fetchall()]
    if "team" not in columns:
        con.execute("ALTER TABLE task ADD COLUMN team TEXT")
    return con


def _catalog_dir() -> str:
    """Return the directory that directly contains package directories."""
    candidates = [os.environ.get("CATALOG_DIR", "")]
    here = os.path.dirname(os.path.abspath(__file__))
    candidates += [os.path.join(os.getcwd(), "agent-catalog"), os.path.join(here, "..", "..", "agent-catalog")]
    for candidate in candidates:
        if not candidate:
            continue
        if os.path.isdir(os.path.join(candidate, "agents")):
            return os.path.abspath(os.path.join(candidate, "agents"))
        if os.path.isdir(os.path.join(candidate, "claim-triage")):
            return os.path.abspath(candidate)
    return os.path.abspath(os.path.join(os.getcwd(), "agent-catalog", "agents"))


def _runtime_url() -> str:
    return os.environ.get("RUNTIME_URL", "http://127.0.0.1:8403").rstrip("/")


def _ops_url() -> str:
    return os.environ.get("OPS_URL", "http://127.0.0.1:8404").rstrip("/")


def _gateway_url() -> str:
    return os.environ.get("GATEWAY_URL", "http://127.0.0.1:8402").rstrip("/")


def _gateway_headers() -> dict[str, str]:
    token = os.environ.get("GATEWAY_APPROVAL_TOKEN", "")
    return {"Authorization": f"Bearer {token}"} if token else {}


def _team_of(request: Request) -> str | None:
    return getattr(request.state, "team", None)


def _can_see(row: sqlite3.Row, request: Request) -> bool:
    team = _team_of(request)
    return team is None or (("team" in row.keys()) and row["team"] == team)


def _task_dict(row: sqlite3.Row, replayed: bool | None = None) -> dict[str, Any]:
    out = {
        "task_id": row["task_id"],
        "trace_id": row["trace_id"],
        "request_no": row["request_no"],
        "agent": row["agent"],
        "version": row["version"],
        "package_digest": row["package_digest"],
        "input": row["input"],
        "caller": json.loads(row["caller_json"]),
        "environment": row["environment"],
        "pilot_group": row["pilot_group"],
        "team": row["team"] if "team" in row.keys() else None,
        "status": row["status"],
        "a2a_state": A2A_STATE.get(row["status"], "FAILED"),
        "result": row["result"],
        "error": row["error"],
        "steps": row["steps"],
        "approval": json.loads(row["approval_json"]) if row["approval_json"] else None,
        "cost_usd": row["cost_usd"],
        "created_at": row["created_at"],
        "updated_at": row["updated_at"],
    }
    if replayed is not None:
        out["replayed"] = replayed
    return out


class PublishIn(BaseModel):
    eval_result: dict[str, Any]
    git_commit: str | None = None
    promote: bool = True
    env: str = "pilot"
    region: str = "default"
    canary_weight: int = 0


def _docket_headers() -> dict[str, str]:
    key = os.environ.get("DOCKET_API_KEY", "")
    return {"Authorization": f"Bearer {key}"} if key else {}


def _docket_tenant() -> str:
    return os.environ.get("DOCKET_TENANT", "denizbank")


def _docket_request(method: str, path: str, body: dict[str, Any] | None = None) -> httpx.Response:
    base = os.environ.get("DOCKET_URL", "").rstrip("/")
    if not base:
        raise HTTPException(status_code=503, detail={"error": "docket_not_configured"})
    try:
        return httpx.request(method, base + path, json=body, headers=_docket_headers(), timeout=15.0)
    except Exception as exc:  # noqa: BLE001
        raise HTTPException(status_code=503, detail={"error": "docket_unreachable", "message": str(exc)[:200]}) from exc


def _docket_error(res: httpx.Response, step: str) -> HTTPException:
    try:
        body: Any = res.json()
        detail = body.get("detail", body) if isinstance(body, dict) else body
    except ValueError:
        detail = res.text[:300]
    code = res.status_code if res.status_code in (400, 401, 403, 404, 409, 422) else 502
    return HTTPException(status_code=code, detail={"error": "docket_error", "step": step, "status": res.status_code, "docket": detail})


class TaskIn(BaseModel):
    request_no: str
    agent: str
    input: str
    caller: dict[str, Any] = Field(default_factory=lambda: {"type": "employee", "id": "anonymous"})
    environment: str = "pilot"
    pilot_group: str | None = None
    version: str | None = None
    team: str | None = None


def _docket_check(agent: str, environment: str = "pilot") -> str | None:
    """Optional: fail-closed if an active docket version cannot be resolved.

    The ``test`` environment runs a draft package through the eval line before it
    is published, so it does not require an active docket deployment.
    """
    if environment == "test":
        return None
    base = os.environ.get("DOCKET_URL", "").rstrip("/")
    if not base:
        return None
    tenant = os.environ.get("DOCKET_TENANT", "denizbank")
    env = os.environ.get("DOCKET_ENV", "prod")
    key = os.environ.get("DOCKET_API_KEY", "")
    try:
        with httpx.Client(timeout=5.0) as client:
            res = client.get(
                f"{base}/v1/agents/{tenant}/{agent}/resolve",
                params={"env": env},
                headers={"Authorization": f"Bearer {key}"},
            )
        if res.status_code != 200:
            raise HTTPException(
                status_code=409,
                detail={"error": "docket_agent_not_active", "status": res.status_code, "agent": agent},
            )
        return str(res.json().get("version", "")) or None
    except HTTPException:
        raise
    except Exception as exc:  # noqa: BLE001 - registry unreachable is fail-closed
        raise HTTPException(status_code=503, detail={"error": "docket_unreachable", "message": str(exc)[:200]}) from exc


def _update(task_id: str, **fields: Any) -> None:
    if not fields:
        return
    fields["updated_at"] = time.time()
    cols = ", ".join(f"{k}=?" for k in fields)
    con = _connect()
    try:
        con.execute(f"UPDATE task SET {cols} WHERE task_id=?", (*fields.values(), task_id))
        con.commit()
    finally:
        con.close()


def _watch_runtime(task_id: str, trace_id: str) -> None:
    base = _runtime_url()
    deadline = time.time() + 120
    while time.time() < deadline:
        con = _connect()
        row = con.execute("SELECT status FROM task WHERE task_id=?", (task_id,)).fetchone()
        con.close()
        if row and row["status"] in {"iptal_edildi", "reddedildi"}:
            return
        with httpx.Client(timeout=5.0) as client:
            status_res = client.get(base + f"/v1/runs/{trace_id}")
        if status_res.status_code == 404:
            time.sleep(0.1)
            continue
        if status_res.status_code != 200:
            _update(task_id, status="basarisiz", error=f"runtime status {status_res.status_code}")
            return
        data = status_res.json()
        status = data.get("status", "basarisiz")
        fields: dict[str, Any] = {
            "status": status,
            "result": data.get("result"),
            "error": data.get("error"),
            "steps": int(data.get("steps", 0) or 0),
            "approval_json": json.dumps(data["approval"], ensure_ascii=False) if data.get("approval") else None,
        }
        if status in TERMINAL:
            cost = 0.0
            try:
                with httpx.Client(timeout=3.0) as client:
                    ops_res = client.get(_ops_url() + f"/v1/runs/{trace_id}")
                if ops_res.status_code == 200:
                    cost = float(ops_res.json().get("cost_usd", 0.0) or 0.0)
            except Exception:  # noqa: BLE001
                pass
            fields["cost_usd"] = cost
        _update(task_id, **fields)
        if status in TERMINAL:
            return
        time.sleep(0.1)
    _update(task_id, status="basarisiz", error="timeout_waiting_for_runtime")


def _run_worker(task_id: str, trace_id: str, payload: dict[str, Any]) -> None:
    base = _runtime_url()
    try:
        with httpx.Client(timeout=10.0) as client:
            res = client.post(base + "/v1/runs", json=payload)
        if res.status_code not in (200, 202):
            _update(task_id, status="basarisiz", error=f"runtime {res.status_code}: {res.text[:200]}")
            return
        _watch_runtime(task_id, trace_id)
    except Exception as exc:  # noqa: BLE001
        _update(task_id, status="basarisiz", error=str(exc)[:300])


@app.middleware("http")
async def _token_gate(request: Request, call_next: Any) -> Any:
    request.state.team = None
    if not request.url.path.startswith("/v1") or request.method == "OPTIONS" or request.url.path.startswith("/v1/webhooks/"):
        return await call_next(request)
    tokens_raw = os.environ.get("PLATFORM_API_TOKENS", "")
    if tokens_raw:
        try:
            tokens = json.loads(tokens_raw)
        except ValueError:
            return JSONResponse(status_code=503, content={"error": "invalid_tokens_config"})
        auth = request.headers.get("authorization", "")
        token = auth[7:] if auth.startswith("Bearer ") else ""
        spec = tokens.get(token)
        if not isinstance(spec, dict) or not spec.get("team"):
            return JSONResponse(status_code=401, content={"error": "unauthorized"})
        request.state.team = str(spec["team"])
        return await call_next(request)
    token = os.environ.get("PLATFORM_API_TOKEN", "")
    if token and request.headers.get("authorization") != f"Bearer {token}":
        return JSONResponse(status_code=401, content={"error": "unauthorized"})
    if token:
        request.state.team = "default"
    return await call_next(request)


@app.get("/healthz")
def healthz() -> dict[str, str]:
    return {"status": "ok"}


@app.post("/v1/agents/{agent}/publish")
def publish_agent(agent: str, body: PublishIn) -> dict[str, Any]:
    """Publish a catalog package to docket: agent → version → signed eval → promote."""
    try:
        package = load_package(_catalog_dir(), agent)
    except PackageError as exc:
        raise HTTPException(status_code=404, detail={"error": "agent_package_not_found", "message": str(exc)}) from exc
    eval_result = body.eval_result
    required = {"suite", "success_rate", "total_cases", "dataset_hash", "harness_version", "started_at", "finished_at", "suites", "attestation", "package_digest"}
    missing = sorted(required - set(eval_result))
    if missing:
        raise HTTPException(status_code=422, detail={"error": "eval_evidence_incomplete", "missing": missing})
    if eval_result.get("package_digest") != package["package_digest"]:
        raise HTTPException(status_code=422, detail={"error": "eval_content_mismatch", "expected": package["package_digest"], "got": eval_result.get("package_digest")})

    tenant = _docket_tenant()
    manifest = docket_manifest(package, tenant=tenant)
    if eval_result.get("suite") != manifest["evals"]["suite"]:
        raise HTTPException(status_code=422, detail={"error": "eval_suite_mismatch", "expected": manifest["evals"]["suite"], "got": eval_result.get("suite")})
    semver = package["version"]

    res = _docket_request("GET", f"/v1/agents/{tenant}/{agent}")
    if res.status_code == 404:
        res = _docket_request("POST", "/v1/agents", {
            "name": agent, "tenant": tenant, "owner_team": package["owner"],
            "purpose": package["purpose"] or f"{agent} agent",
        })
        if res.status_code not in (200, 201):
            raise _docket_error(res, "create_agent")
    elif res.status_code != 200:
        raise _docket_error(res, "get_agent")
    agent_detail = res.json() if res.status_code == 200 else {}

    existing = False
    res = _docket_request("POST", f"/v1/agents/{tenant}/{agent}/versions", {
        "manifest": manifest, "git_commit": body.git_commit,
    })
    if res.status_code == 201:
        state = "draft"
    elif res.status_code == 409:
        existing = True
        listing = _docket_request("GET", f"/v1/agents/{tenant}/{agent}/versions")
        if listing.status_code != 200:
            raise _docket_error(listing, "list_versions")
        found = next((v for v in listing.json().get("versions", []) if v.get("semver") == semver), None)
        if not found:
            raise _docket_error(res, "create_version")
        state = found.get("state", "draft")
    else:
        raise _docket_error(res, "create_version")

    if state == "draft":
        res = _docket_request("POST", f"/v1/agents/{tenant}/{agent}/versions/{semver}:validate", eval_result)
        if res.status_code not in (200, 201):
            raise _docket_error(res, "validate_version")
        state = res.json().get("state", "validated")

    promotion = None
    if body.promote and state not in {"candidate", "active"}:
        res = _docket_request("POST", f"/v1/agents/{tenant}/{agent}/versions/{semver}:promote", {
            "env": body.env, "region": body.region, "canary_weight": body.canary_weight,
        })
        if res.status_code not in (200, 201):
            raise _docket_error(res, "promote_version")
        promotion = res.json()
        state = promotion.get("state") or promotion.get("status") or state

    return {
        "tenant": tenant,
        "agent": agent,
        "version": semver,
        "package_digest": package["package_digest"],
        "evals_digest": package["evals_digest"],
        "eval_success_rate": eval_result.get("success_rate"),
        "eval_total_cases": eval_result.get("total_cases"),
        "state": state,
        "promotion": promotion,
        "already_published": existing,
        "agent_detail_state": agent_detail.get("state") if isinstance(agent_detail, dict) else None,
    }


@app.post("/v1/tasks")
def create_task(body: TaskIn, request: Request) -> Any:
    team = _team_of(request) or body.team
    con = _connect()
    try:
        existing = con.execute("SELECT * FROM task WHERE request_no=?", (body.request_no,)).fetchone()
        if existing:
            if team is not None and (existing["team"] or None) != team:
                raise HTTPException(status_code=409, detail={"error": "request_no_conflict"})
            return JSONResponse(status_code=200, content=_task_dict(existing, replayed=True))
        quotas_raw = os.environ.get("TEAM_QUOTAS", "")
        if quotas_raw and team:
            try:
                quota = int(json.loads(quotas_raw).get(team, 0) or 0)
            except (ValueError, AttributeError, TypeError):
                quota = 0
            if quota > 0:
                active = con.execute(
                    "SELECT COUNT(*) FROM task WHERE team=? AND status IN ('sirada','calisiyor')",
                    (team,),
                ).fetchone()[0]
                if active >= quota:
                    raise HTTPException(status_code=429, detail={"error": "team_quota_exceeded", "team": team, "quota": quota})
        try:
            package = load_package(_catalog_dir(), body.agent)
        except PackageError as exc:
            raise HTTPException(status_code=404, detail={"error": "agent_package_not_found", "message": str(exc)}) from exc
        version = package["version"]
        docket_version = _docket_check(body.agent, body.environment)
        if docket_version:
            version = docket_version
        trace_id = "tkp_" + uuid.uuid4().hex[:12]
        now = time.time()
        con.execute(
            """INSERT INTO task (task_id,trace_id,request_no,agent,version,package_digest,input,caller_json,
                                 environment,pilot_group,status,created_at,updated_at,team)
               VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
            (
                trace_id, trace_id, body.request_no, body.agent, version, package["package_digest"],
                body.input, json.dumps(body.caller, ensure_ascii=False), body.environment,
                body.pilot_group, "sirada", now, now, team,
            ),
        )
        con.commit()
        row = con.execute("SELECT * FROM task WHERE task_id=?", (trace_id,)).fetchone()
    finally:
        con.close()

    manifest = {
        "agent": package["agent"],
        "version": version,
        "tools": package["tools"],
        "risk_level": package["risk_level"],
        "pilot_groups": package["pilot_groups"],
        "model": package["model"],
        "owner": package["owner"],
    }
    payload = {
        "trace_id": trace_id,
        "request_id": body.request_no,
        "agent": body.agent,
        "version": version,
        "package_digest": package["package_digest"],
        "manifest": manifest,
        "prompt": package["prompt"],
        "input": body.input,
        "user": body.caller,
        "environment": body.environment,
        "pilot_group": body.pilot_group,
        "chain": [body.agent],
        "max_steps": 4,
    }
    threading.Thread(target=_run_worker, args=(trace_id, trace_id, payload), daemon=True).start()
    return JSONResponse(status_code=201, content=_task_dict(row, replayed=False))


@app.get("/v1/tasks")
def list_tasks(request: Request, limit: int = 50) -> dict[str, Any]:
    limit = max(1, min(limit, 200))
    team = _team_of(request)
    con = _connect()
    try:
        if team is None:
            rows = con.execute("SELECT * FROM task ORDER BY created_at DESC LIMIT ?", (limit,)).fetchall()
        else:
            rows = con.execute("SELECT * FROM task WHERE team=? ORDER BY created_at DESC LIMIT ?", (team, limit)).fetchall()
        return {"tasks": [_task_dict(r) for r in rows], "total": len(rows)}
    finally:
        con.close()


@app.get("/v1/tasks/{task_id}")
def get_task(task_id: str, request: Request) -> Any:
    con = _connect()
    try:
        row = con.execute("SELECT * FROM task WHERE task_id=? OR trace_id=?", (task_id, task_id)).fetchone()
        if row is None or not _can_see(row, request):
            raise HTTPException(status_code=404, detail={"error": "task_not_found", "task_id": task_id})
        return _task_dict(row)
    finally:
        con.close()


@app.post("/v1/tasks/{task_id}/cancel")
def cancel_task(task_id: str, request: Request) -> Any:
    con = _connect()
    try:
        row = con.execute("SELECT * FROM task WHERE task_id=? OR trace_id=?", (task_id, task_id)).fetchone()
        if row is None or not _can_see(row, request):
            raise HTTPException(status_code=404, detail={"error": "task_not_found", "task_id": task_id})
        try:
            with httpx.Client(timeout=5.0) as client:
                client.post(_runtime_url() + f"/v1/runs/{row['trace_id']}/cancel")
        except Exception:  # noqa: BLE001 - task row is still marked cancelled
            pass
        if row["status"] not in TERMINAL:
            con.execute(
                "UPDATE task SET status='iptal_edildi', updated_at=? WHERE task_id=?",
                (time.time(), row["task_id"]),
            )
            con.commit()
        fresh = con.execute("SELECT * FROM task WHERE task_id=?", (row["task_id"],)).fetchone()
        return _task_dict(fresh)
    finally:
        con.close()


class ApproveIn(BaseModel):
    approver: str = Field(min_length=1)


class DenyIn(BaseModel):
    approver: str = Field(min_length=1)
    reason: str | None = None


@app.post("/v1/tasks/{task_id}/approve")
def approve_task(task_id: str, body: ApproveIn, request: Request) -> Any:
    con = _connect()
    try:
        row = con.execute("SELECT * FROM task WHERE task_id=? OR trace_id=?", (task_id, task_id)).fetchone()
        if row is None or not _can_see(row, request):
            raise HTTPException(status_code=404, detail={"error": "task_not_found", "task_id": task_id})
        if row["status"] != "onay_bekliyor":
            raise HTTPException(status_code=409, detail={"error": "task_not_waiting_for_approval", "status": row["status"]})
        approval = json.loads(row["approval_json"] or "{}")
        if not approval.get("tool"):
            raise HTTPException(status_code=409, detail={"error": "approval_missing_tool"})
        try:
            with httpx.Client(timeout=5.0) as client:
                gres = client.post(
                    _gateway_url() + "/v1/approvals",
                    json={
                        "trace_id": row["trace_id"], "tool": approval["tool"],
                        "args": approval.get("args") or {}, "approved_by": body.approver, "single_use": True,
                    },
                    headers=_gateway_headers(),
                )
        except Exception as exc:  # noqa: BLE001
            raise HTTPException(status_code=503, detail={"error": "gateway_unreachable", "message": str(exc)[:200]}) from exc
        if gres.status_code not in (200, 201):
            raise HTTPException(status_code=502, detail={"error": "gateway_approval_failed", "status": gres.status_code, "gateway": gres.text[:200]})
        approval_id = gres.json()["approval_id"]
        try:
            with httpx.Client(timeout=5.0) as client:
                rres = client.post(
                    _runtime_url() + f"/v1/runs/{row['trace_id']}/resume",
                    json={"approval_id": approval_id},
                )
        except Exception as exc:  # noqa: BLE001
            raise HTTPException(status_code=503, detail={"error": "runtime_unreachable", "message": str(exc)[:200]}) from exc
        if rres.status_code not in (200, 202):
            raise HTTPException(status_code=502, detail={"error": "runtime_resume_failed", "status": rres.status_code, "runtime": rres.text[:200]})
        approval.update({"approved_by": body.approver, "gateway_approval_id": approval_id})
        con.execute(
            "UPDATE task SET status='calisiyor', approval_json=?, updated_at=? WHERE task_id=?",
            (json.dumps(approval, ensure_ascii=False), time.time(), row["task_id"]),
        )
        con.commit()
        fresh = con.execute("SELECT * FROM task WHERE task_id=?", (row["task_id"],)).fetchone()
        task_id_value, trace_value = row["task_id"], row["trace_id"]
        result = _task_dict(fresh)
    finally:
        con.close()
    threading.Thread(target=_watch_runtime, args=(task_id_value, trace_value), daemon=True).start()
    return result


@app.post("/v1/tasks/{task_id}/deny")
def deny_task(task_id: str, body: DenyIn, request: Request) -> Any:
    con = _connect()
    try:
        row = con.execute("SELECT * FROM task WHERE task_id=? OR trace_id=?", (task_id, task_id)).fetchone()
        if row is None or not _can_see(row, request):
            raise HTTPException(status_code=404, detail={"error": "task_not_found", "task_id": task_id})
        if row["status"] != "onay_bekliyor":
            raise HTTPException(status_code=409, detail={"error": "task_not_waiting_for_approval", "status": row["status"]})
        try:
            with httpx.Client(timeout=5.0) as client:
                client.post(_runtime_url() + f"/v1/runs/{row['trace_id']}/cancel")
        except Exception:  # noqa: BLE001
            pass
        approval = json.loads(row["approval_json"] or "{}")
        approval.update({"denied_by": body.approver, "reason": body.reason or "insan reddetti"})
        error = f"approval_denied: {body.reason}" if body.reason else "approval_denied"
        con.execute(
            "UPDATE task SET status='reddedildi', error=?, approval_json=?, updated_at=? WHERE task_id=?",
            (error, json.dumps(approval, ensure_ascii=False), time.time(), row["task_id"]),
        )
        con.commit()
        fresh = con.execute("SELECT * FROM task WHERE task_id=?", (row["task_id"],)).fetchone()
        return _task_dict(fresh)
    finally:
        con.close()


@app.get("/v1/fleet")
def fleet(request: Request) -> dict[str, Any]:
    team = _team_of(request)
    con = _connect()
    try:
        if team is None:
            rows = con.execute("SELECT status, COUNT(*) AS c, COALESCE(SUM(cost_usd),0) AS cost FROM task GROUP BY status").fetchall()
        else:
            rows = con.execute(
                "SELECT status, COUNT(*) AS c, COALESCE(SUM(cost_usd),0) AS cost FROM task WHERE team=? GROUP BY status",
                (team,),
            ).fetchall()
        counts = {r["status"]: r["c"] for r in rows}
        return {"team": team, "counts": counts, "total_tasks": sum(counts.values()),
                "total_cost_usd": round(sum(float(r["cost"]) for r in rows), 6),
                "active": sum(counts.get(s, 0) for s in ACTIVE)}
    finally:
        con.close()


@app.get("/v1/tasks/{task_id}/trace")
def task_trace(task_id: str, request: Request) -> dict[str, Any]:
    con = _connect()
    try:
        row = con.execute("SELECT * FROM task WHERE task_id=? OR trace_id=?", (task_id, task_id)).fetchone()
        if row is None or not _can_see(row, request):
            raise HTTPException(status_code=404, detail={"error": "task_not_found", "task_id": task_id})
        trace_id = row["trace_id"]
    finally:
        con.close()
    try:
        res = httpx.get(_ops_url() + f"/v1/runs/{trace_id}", timeout=5.0)
    except Exception as exc:  # noqa: BLE001
        return {"trace_id": trace_id, "available": False, "error": str(exc)[:200], "spans": []}
    if res.status_code != 200:
        return {"trace_id": trace_id, "available": False, "status": res.status_code, "spans": []}
    data = res.json()
    return {
        "trace_id": trace_id, "available": True, "spans": data.get("spans", []),
        "duration_ms": data.get("duration_ms"), "tokens": data.get("tokens"), "cost_usd": data.get("cost_usd"),
    }


@app.post("/v1/webhooks/{source}", status_code=202)
async def webhook(source: str, request: Request) -> Any:
    secret = os.environ.get("WEBHOOK_SECRET", "")
    if not secret:
        return JSONResponse(status_code=503, content={"error": "webhook_not_configured"})
    raw = await request.body()
    signature = request.headers.get("x-hub-signature-256") or request.headers.get("x-signature") or ""
    expected = "sha256=" + hmac.new(secret.encode("utf-8"), raw, hashlib.sha256).hexdigest()
    if not hmac.compare_digest(signature, expected):
        return JSONResponse(status_code=401, content={"error": "invalid_signature"})
    try:
        payload = json.loads(raw)
    except ValueError:
        return JSONResponse(status_code=400, content={"error": "invalid_json"})
    if not isinstance(payload, dict):
        return JSONResponse(status_code=400, content={"error": "invalid_payload"})
    delivery = request.headers.get("x-github-delivery") or request.headers.get("x-jira-webhook-id") or ""
    request_no = payload.get("request_no") or delivery
    agent, text = payload.get("agent"), payload.get("input")
    if not request_no or not agent or not isinstance(text, str):
        return JSONResponse(status_code=422, content={"error": "request_no_agent_input_required"})
    task = TaskIn(
        request_no=str(request_no), agent=str(agent), input=text,
        caller=payload.get("caller") or {"type": "system", "id": source},
        environment=str(payload.get("environment") or "pilot"),
        pilot_group=payload.get("pilot_group"), team=str(payload.get("team") or "webhook"),
    )
    res = create_task(task, request)
    if res.status_code == 200:
        return res
    return JSONResponse(status_code=202, content=json.loads(res.body))
