"""platform-api stage 1: invoke one agent, ask status, cancel.

A task row owns a trace_id (takip_no).  Same `request_no` twice returns the
same task and never starts a second run.  The worker calls agent-runtime; the
runtime in turn talks only to agent-gateway.  The console calls this API only.
"""

from __future__ import annotations

import base64
import fcntl
import hashlib
import hmac
import json
import os
import re
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import uuid
from collections import deque
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Iterator

import httpx
from fastapi import FastAPI, HTTPException, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

from agent_catalog.evals import docket_manifest, export_evals
from agent_catalog.flow import FlowError, list_flows, load_flow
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

# In-process task queue: pending items wait in FIFO order; at most
# QUEUE_CONCURRENCY tasks run at once. Pending payloads are persisted on the
# task row (`payload_json`) so a restart can requeue tasks still in `sirada`.
_PENDING: deque[tuple[str, str, dict[str, Any]]] = deque()
_PENDING_IDS: set[str] = set()
_ACTIVE_TASKS: set[str] = set()
_QUEUE_LOCK = threading.RLock()
QUEUE_CONCURRENCY_DEFAULT = 6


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
            team TEXT,
            parent_trace_id TEXT,
            chain_json TEXT,
            flow_name TEXT,
            flow_steps_json TEXT,
            payload_json TEXT,
            session_id TEXT
        );
        CREATE TABLE IF NOT EXISTS promotion (
            promotion_id TEXT PRIMARY KEY,
            agent TEXT NOT NULL,
            version TEXT NOT NULL,
            package_digest TEXT NOT NULL,
            evals_digest TEXT,
            eval_result_json TEXT NOT NULL,
            git_commit TEXT,
            env TEXT NOT NULL,
            region TEXT NOT NULL,
            canary_weight INTEGER NOT NULL DEFAULT 0,
            team TEXT,
            requested_by TEXT,
            status TEXT NOT NULL,
            approver TEXT,
            reason TEXT,
            publish_result_json TEXT,
            created_at REAL NOT NULL,
            decided_at REAL
        );
        """
    )
    columns = [r[1] for r in con.execute("PRAGMA table_info(task)").fetchall()]
    if "team" not in columns:
        con.execute("ALTER TABLE task ADD COLUMN team TEXT")
    if "parent_trace_id" not in columns:
        con.execute("ALTER TABLE task ADD COLUMN parent_trace_id TEXT")
    if "chain_json" not in columns:
        con.execute("ALTER TABLE task ADD COLUMN chain_json TEXT")
    if "flow_name" not in columns:
        con.execute("ALTER TABLE task ADD COLUMN flow_name TEXT")
    if "flow_steps_json" not in columns:
        con.execute("ALTER TABLE task ADD COLUMN flow_steps_json TEXT")
    if "payload_json" not in columns:
        con.execute("ALTER TABLE task ADD COLUMN payload_json TEXT")
    if "session_id" not in columns:
        con.execute("ALTER TABLE task ADD COLUMN session_id TEXT")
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
        "parent_trace_id": row["parent_trace_id"] if "parent_trace_id" in row.keys() else None,
        "chain": json.loads(row["chain_json"]) if "chain_json" in row.keys() and row["chain_json"] else [row["agent"]],
        "flow_name": row["flow_name"] if "flow_name" in row.keys() else None,
        "flow_steps": (json.loads(row["flow_steps_json"]) if "flow_steps_json" in row.keys() and row["flow_steps_json"] else []),
        "session_id": row["session_id"] if "session_id" in row.keys() else None,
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
    requested_by: str | None = None


class PromotionDecisionIn(BaseModel):
    approver: str = Field(min_length=1)
    reason: str | None = None


def _promotion_dict(row: sqlite3.Row) -> dict[str, Any]:
    return {
        "promotion_id": row["promotion_id"],
        "agent": row["agent"],
        "version": row["version"],
        "package_digest": row["package_digest"],
        "evals_digest": row["evals_digest"],
        "env": row["env"],
        "region": row["region"],
        "canary_weight": row["canary_weight"],
        "team": row["team"],
        "requested_by": row["requested_by"],
        "status": row["status"],
        "approver": row["approver"],
        "reason": row["reason"],
        "created_at": row["created_at"],
        "decided_at": row["decided_at"],
        "eval_success_rate": json.loads(row["eval_result_json"]).get("success_rate"),
        "eval_total_cases": json.loads(row["eval_result_json"]).get("total_cases"),
        "publish_result": json.loads(row["publish_result_json"]) if row["publish_result_json"] else None,
    }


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


def _docket_runtime_approval(row: Any, approval: dict[str, Any], approver: str, decision: str,
                             reason: str | None = None) -> str | None:
    """Record/decide the human approval in docket; fail-closed when DOCKET_URL is set."""
    base = os.environ.get("DOCKET_URL", "").rstrip("/")
    if not base:
        return None
    tool = approval.get("tool")
    args_digest = approval.get("args_digest")
    if not tool or not args_digest:
        raise HTTPException(status_code=409, detail={"error": "approval_missing_tool_or_digest"})
    created = _docket_request("POST", "/v1/runtime-approvals", {
        "tenant": _docket_tenant(), "trace_id": row["trace_id"], "tool": tool,
        "args_digest": args_digest, "requested_by": approver, "ttl_seconds": 900,
    })
    if created.status_code != 201:
        raise _docket_error(created, "runtime_approval_create")
    approval_id = created.json()["id"]
    decided = _docket_request("POST", f"/v1/runtime-approvals/{approval_id}/decide",
                              {"decision": decision, "reason": reason})
    if decided.status_code != 200:
        raise _docket_error(decided, "runtime_approval_decide")
    return str(approval_id)


class TaskIn(BaseModel):
    request_no: str
    agent: str
    input: str
    caller: dict[str, Any] = Field(default_factory=lambda: {"type": "employee", "id": "anonymous"})
    environment: str = "pilot"
    pilot_group: str | None = None
    version: str | None = None
    team: str | None = None
    parent_trace_id: str | None = None
    chain: list[str] | None = None
    session_id: str | None = None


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


def _queue_concurrency() -> int:
    try:
        value = int(os.environ.get("QUEUE_CONCURRENCY", str(QUEUE_CONCURRENCY_DEFAULT)) or QUEUE_CONCURRENCY_DEFAULT)
    except ValueError:
        value = QUEUE_CONCURRENCY_DEFAULT
    return max(1, min(value, 32))


def _queue_snapshot() -> dict[str, int]:
    with _QUEUE_LOCK:
        return {"concurrency": _queue_concurrency(), "active": len(_ACTIVE_TASKS), "queued": len(_PENDING)}


def _pump_queue() -> None:
    """Start pending tasks while concurrency slots are free."""
    starting: list[tuple[str, str, dict[str, Any]]] = []
    with _QUEUE_LOCK:
        limit = _queue_concurrency()
        while _PENDING and len(_ACTIVE_TASKS) < limit:
            task_id, trace_id, payload = _PENDING.popleft()
            _PENDING_IDS.discard(task_id)
            con = _connect()
            try:
                row = con.execute("SELECT status FROM task WHERE task_id=?", (task_id,)).fetchone()
            finally:
                con.close()
            if not row or row["status"] != "sirada":
                continue
            _ACTIVE_TASKS.add(task_id)
            starting.append((task_id, trace_id, payload))
    for task_id, trace_id, payload in starting:
        threading.Thread(
            target=_run_queued_task, args=(task_id, trace_id, payload), daemon=True,
            name=f"task-{task_id}",
        ).start()


def _enqueue_task(task_id: str, trace_id: str, payload: dict[str, Any]) -> None:
    with _QUEUE_LOCK:
        if task_id in _ACTIVE_TASKS or task_id in _PENDING_IDS:
            return
        _PENDING.append((task_id, trace_id, payload))
        _PENDING_IDS.add(task_id)
    _pump_queue()


def _run_queued_task(task_id: str, trace_id: str, payload: dict[str, Any]) -> None:
    try:
        _run_worker(task_id, trace_id, payload)
    except Exception as exc:  # noqa: BLE001 - a crashed worker must free its slot
        _update(task_id, status="basarisiz", error=str(exc)[:300])
    finally:
        with _QUEUE_LOCK:
            _ACTIVE_TASKS.discard(task_id)
        _pump_queue()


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
    con = _connect()
    try:
        row = con.execute("SELECT status FROM task WHERE task_id=?", (task_id,)).fetchone()
    finally:
        con.close()
    if row and row["status"] == "iptal_edildi":
        return
    _update(task_id, status="calisiyor")
    base = _runtime_url()
    try:
        with httpx.Client(timeout=10.0) as client:
            res = client.post(base + "/v1/runs", json=payload)
        if res.status_code not in (200, 202):
            _update(task_id, status="basarisiz", error=f"runtime {res.status_code}: {res.text[:200]}")
            return
        con = _connect()
        try:
            now_row = con.execute("SELECT status FROM task WHERE task_id=?", (task_id,)).fetchone()
        finally:
            con.close()
        if now_row and now_row["status"] == "iptal_edildi":
            try:
                with httpx.Client(timeout=3.0) as client:
                    client.post(base + f"/v1/runs/{trace_id}/cancel")
            except Exception:  # noqa: BLE001
                pass
            return
        _watch_runtime(task_id, trace_id)
    except Exception as exc:  # noqa: BLE001
        _update(task_id, status="basarisiz", error=str(exc)[:300])


@app.middleware("http")
async def _token_gate(request: Request, call_next: Any) -> Any:
    request.state.team = None
    request.state.token_claims = None
    if not request.url.path.startswith("/v1") or request.method == "OPTIONS" or request.url.path.startswith("/v1/webhooks/") or request.url.path == "/v1/tokens/exchange":
        return await call_next(request)
    auth = request.headers.get("authorization", "")
    token = auth[7:] if auth.startswith("Bearer ") else ""
    tokens_raw = os.environ.get("PLATFORM_API_TOKENS", "")
    static_token = os.environ.get("PLATFORM_API_TOKEN", "")
    tokens: dict[str, Any] = {}
    if tokens_raw:
        try:
            loaded = json.loads(tokens_raw)
        except ValueError:
            return JSONResponse(status_code=503, content={"error": "invalid_tokens_config"})
        if isinstance(loaded, dict):
            tokens = loaded
    if token and token in tokens:
        spec = tokens.get(token)
        if not isinstance(spec, dict) or not spec.get("team"):
            return JSONResponse(status_code=401, content={"error": "unauthorized"})
        request.state.team = str(spec["team"])
        return await call_next(request)
    if static_token and hmac.compare_digest(token, static_token):
        request.state.team = "default"
        return await call_next(request)
    if token and os.environ.get("TOKEN_EXCHANGE_KEY"):
        try:
            claims = _verify_exchange_jwt(token)
        except HTTPException:
            return JSONResponse(status_code=401, content={"error": "unauthorized"})
        request.state.token_claims = claims
        request.state.team = claims.get("team")
        return await call_next(request)
    if tokens_raw or static_token or os.environ.get("TOKEN_EXCHANGE_KEY"):
        return JSONResponse(status_code=401, content={"error": "unauthorized"})
    return await call_next(request)


def _verify_exchange_jwt(token: str) -> dict[str, Any]:
    key = os.environ.get("TOKEN_EXCHANGE_KEY", "")
    if not key:
        raise HTTPException(status_code=401, detail={"error": "invalid_token"})
    try:
        header_b64 = token.split(".")[0]
        header = json.loads(base64.urlsafe_b64decode(header_b64 + "=" * (-len(header_b64) % 4)))
        if header.get("alg") != "HS256":
            raise ValueError("unsupported alg")
    except Exception as exc:  # noqa: BLE001
        raise HTTPException(status_code=401, detail={"error": "invalid_token", "message": str(exc)[:120]}) from exc
    claims = _jwt_verify(token, key)
    if claims.get("iss") != "platform-api":
        raise HTTPException(status_code=401, detail={"error": "invalid_token", "message": "issuer"})
    expected_aud = os.environ.get("PLATFORM_API_AUDIENCE", "platform-api")
    aud = claims.get("aud")
    audiences = aud if isinstance(aud, list) else [aud]
    if expected_aud not in audiences:
        raise HTTPException(status_code=401, detail={"error": "invalid_audience", "expected": expected_aud})
    if not claims.get("team"):
        raise HTTPException(status_code=401, detail={"error": "invalid_token", "message": "team claim missing"})
    return claims


@app.get("/healthz")
def healthz() -> dict[str, str]:
    return {"status": "ok"}


@contextmanager
def _repo_lock(repo: str) -> Iterator[None]:
    """Serialize catalog writes/proposes across threads/processes (advisory flock)."""
    path = os.path.join(repo, ".catalog.lock")
    with open(path, "a+", encoding="utf-8") as handle:
        fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
        try:
            yield
        finally:
            fcntl.flock(handle.fileno(), fcntl.LOCK_UN)


class DraftIn(BaseModel):
    prompt: str | None = None
    skill_content: str | None = None
    skill_name: str | None = None
    expected_digest: str | None = None


@app.post("/v1/agents/{agent}/draft")
def save_draft(agent: str, body: DraftIn, request: Request) -> dict[str, Any]:
    """Self-service editor: write prompt/skill into the team package; digest changes, eval must re-run."""
    try:
        package = load_package(_catalog_dir(), agent)
    except PackageError as exc:
        raise HTTPException(status_code=404, detail={"error": "agent_package_not_found", "message": str(exc)}) from exc
    team = _team_of(request)
    if team is not None and team != package["owner"]:
        raise HTTPException(status_code=403, detail={"error": "team_scope_denied", "owner": package["owner"]})
    repo = os.path.dirname(os.path.abspath(_catalog_dir()))
    root = os.path.abspath(os.path.join(_catalog_dir(), agent))
    with _repo_lock(repo):
        package = load_package(_catalog_dir(), agent)
        team = _team_of(request)
        if team is not None and team != package["owner"]:
            raise HTTPException(status_code=403, detail={"error": "team_scope_denied", "owner": package["owner"]})
        if body.expected_digest is not None and body.expected_digest != package["package_digest"]:
            raise HTTPException(status_code=409, detail={
                "error": "digest_conflict", "expected": body.expected_digest,
                "current": package["package_digest"], "hint": "reload the package and re-apply your draft",
            })
        changed: list[str] = []
        if body.prompt is not None:
            prompt_path = os.path.join(root, "prompt.md")
            with open(prompt_path, "w", encoding="utf-8") as fh:
                fh.write(body.prompt)
            changed.append("prompt.md")
        if body.skill_content is not None:
            skills = package.get("skills") or []
            target = body.skill_name or (skills[0]["name"] if skills else "")
            if not target or not any(s["name"] == target for s in skills):
                raise HTTPException(status_code=404, detail={"error": "skill_not_found", "skill": target})
            skill_path = os.path.join(root, "skills", target, "SKILL.md")
            with open(skill_path, "w", encoding="utf-8") as fh:
                fh.write(body.skill_content)
            changed.append(f"skills/{target}/SKILL.md")
        if not changed:
            raise HTTPException(status_code=422, detail={"error": "no_draft_fields"})
        updated = load_package(_catalog_dir(), agent)
    return {"agent": agent, "changed": changed, "package_digest": updated["package_digest"],
            "evals_digest": updated["evals_digest"], "next": "POST /eval then /publish"}


class ProposeIn(BaseModel):
    branch: str = Field(min_length=1, max_length=80)
    title: str = Field(min_length=1, max_length=120)
    body: str | None = None
    base: str = "main"
    expected_digest: str | None = None


def _propose_commit(repo: str, catalog_dir: str, agent: str, branch: str, title: str,
                    github_repo: str, token: str) -> str:
    """Commit the draft on a fresh branch in a throwaway worktree; never touches the main checkout."""
    wt = tempfile.mkdtemp(prefix="aplat-propose-")
    os.rmdir(wt)

    def run(*args: str) -> subprocess.CompletedProcess[str]:
        return subprocess.run(list(args), capture_output=True, text=True)

    try:
        added = run("git", "-C", repo, "worktree", "add", "--detach", wt, "HEAD")
        if added.returncode != 0:
            raise HTTPException(status_code=409, detail={"error": "worktree_create_failed", "detail": added.stderr[-300:]})
        src = os.path.join(catalog_dir, agent)
        dst = os.path.join(wt, "agents", agent)
        if os.path.isdir(src):
            os.makedirs(os.path.dirname(dst), exist_ok=True)
            shutil.copytree(src, dst, dirs_exist_ok=True,
                            ignore=shutil.ignore_patterns("__pycache__", ".pytest_cache"))
        checkout = run("git", "-C", wt, "checkout", "-b", branch)
        if checkout.returncode != 0:
            raise HTTPException(status_code=409, detail={"error": "branch_create_failed", "detail": checkout.stderr[-300:]})
        staged = run("git", "-C", wt, "add", os.path.join("agents", agent))
        if staged.returncode != 0:
            raise HTTPException(status_code=500, detail={"error": "add_failed", "detail": staged.stderr[-300:]})
        if run("git", "-C", wt, "diff", "--cached", "--quiet").returncode == 0:
            raise HTTPException(status_code=409, detail={"error": "no_changes_to_propose"})
        commit = run("git", "-C", wt, "-c", "user.name=agent-platform", "-c", "user.email=agent-platform@local",
                     "commit", "-m", title)
        if commit.returncode != 0:
            raise HTTPException(status_code=500, detail={"error": "commit_failed", "detail": commit.stderr[-300:]})
        commit_sha = run("git", "-C", wt, "rev-parse", "HEAD").stdout.strip()
        if github_repo and token:
            push = run("git", "-C", wt, "-c", "credential.helper=", "push",
                       f"https://x-access-token:{token}@github.com/{github_repo}.git",
                       f"HEAD:refs/heads/{branch}")
            if push.returncode != 0:
                raise HTTPException(status_code=502, detail={"error": "push_failed", "detail": push.stderr[-300:]})
        return commit_sha
    finally:
        run("git", "-C", repo, "worktree", "remove", "--force", wt)
        shutil.rmtree(wt, ignore_errors=True)


@app.post("/v1/agents/{agent}/propose", status_code=201)
def propose_draft(agent: str, body: ProposeIn, request: Request) -> dict[str, Any]:
    """Commit the package draft on a branch and open a GitHub PR when GITHUB_REPO/token are configured."""
    if not re.fullmatch(r"[A-Za-z0-9._/-]+", body.branch) or ".." in body.branch or body.branch.startswith(("-", "/")) or body.branch.endswith(("/", ".lock")):
        raise HTTPException(status_code=422, detail={"error": "invalid_branch"})
    package = load_package(_catalog_dir(), agent)
    team = _team_of(request)
    if team is not None and team != package["owner"]:
        raise HTTPException(status_code=403, detail={"error": "team_scope_denied", "owner": package["owner"]})
    repo = os.path.dirname(os.path.abspath(_catalog_dir()))
    github_repo = os.environ.get("GITHUB_REPO", "")
    token = os.environ.get("GITHUB_TOKEN", "")
    with _repo_lock(repo):
        package = load_package(_catalog_dir(), agent)
        team = _team_of(request)
        if team is not None and team != package["owner"]:
            raise HTTPException(status_code=403, detail={"error": "team_scope_denied", "owner": package["owner"]})
        if body.expected_digest is not None and body.expected_digest != package["package_digest"]:
            raise HTTPException(status_code=409, detail={"error": "digest_conflict", "expected": body.expected_digest,
                                                        "current": package["package_digest"]})
        if not os.path.isdir(os.path.join(repo, ".git")):
            raise HTTPException(status_code=409, detail={"error": "catalog_not_a_git_repo"})
        exists = subprocess.run(["git", "-C", repo, "rev-parse", "--verify", f"refs/heads/{body.branch}"],
                                capture_output=True, text=True)
        if exists.returncode == 0:
            raise HTTPException(status_code=409, detail={"error": "branch_exists", "branch": body.branch})
        commit_sha = _propose_commit(repo, _catalog_dir(), agent, body.branch, body.title, github_repo, token)
    result: dict[str, Any] = {"agent": agent, "branch": body.branch, "commit": commit_sha, "pr": None}
    if github_repo and token:
        try:
            res = httpx.post(
                f"https://api.github.com/repos/{github_repo}/pulls",
                headers={"Authorization": f"Bearer {token}", "Accept": "application/vnd.github+json"},
                json={"title": body.title, "head": body.branch, "base": body.base, "body": body.body or ""},
                timeout=10.0,
            )
            res.raise_for_status()
            data = res.json()
            result["pr"] = {"number": data.get("number"), "url": data.get("html_url")}
        except Exception as exc:  # noqa: BLE001
            raise HTTPException(status_code=502, detail={"error": "github_pr_failed", "message": str(exc)[:200]}) from exc
    return result


class EvalIn(BaseModel):
    harness_version: str = "docket-evalkit-0.1.4"


def _execute_eval(package: dict[str, Any], agent: str, request: Request, harness_version: str) -> dict[str, Any]:
    """Run docket-evalkit against this live API and return signed evidence (no CLI needed by the team)."""
    sign_key = os.environ.get("EVAL_SIGN_KEY") or os.environ.get("REGISTRY_EVAL_KEY") or ""
    if not sign_key:
        raise HTTPException(status_code=503, detail={"error": "eval_signing_not_configured"})
    cli = shutil.which("docket-evalkit") or str(Path(sys.executable).parent / "docket-evalkit")
    if not os.path.isfile(cli):
        raise HTTPException(status_code=503, detail={"error": "evalkit_unavailable"})
    tmp = tempfile.mkdtemp(prefix="self-service-eval-")
    try:
        dataset = os.path.join(tmp, "cases.jsonl")
        out = os.path.join(tmp, "eval.json")
        export_evals(package, dataset)
        manifest = docket_manifest(package, tenant=_docket_tenant())
        env = os.environ.copy()
        env.update({
            "REGISTRY_EVAL_KEY": sign_key, "PLATFORM_API_URL": str(request.base_url).rstrip("/"),
            "EVAL_AGENT": agent, "EVAL_ENVIRONMENT": "test",
        })
        auth = request.headers.get("authorization", "")
        if auth.lower().startswith("bearer "):
            env["PLATFORM_API_TOKEN"] = auth[7:]
        run = subprocess.run(
            [cli, "run", "--dataset", dataset, "--target", "agent_catalog.eval_target:run",
             "--harness-version", harness_version, "--suite", manifest["evals"]["suite"], "--out", out,
             "--package-digest", package["package_digest"], "--sign-key-env", "REGISTRY_EVAL_KEY"],
            cwd=os.getcwd(), env=env, capture_output=True, text=True, timeout=120,
        )
        if run.returncode != 0:
            tail = (run.stderr or run.stdout)[-300:]
            raise HTTPException(status_code=502, detail={"error": "eval_run_failed", "message": tail})
        evidence = json.loads(Path(out).read_text(encoding="utf-8"))
        try:
            from docket.eval_attestation import verify_attestation
            from docket.signers import HmacSigner
            verify_attestation(evidence, HmacSigner(sign_key), required=True)
        except Exception as exc:  # noqa: BLE001
            raise HTTPException(status_code=502, detail={"error": "eval_attestation_invalid", "message": str(exc)[:200]}) from exc
        return evidence
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


@app.post("/v1/agents/{agent}/eval")
def eval_agent(agent: str, body: EvalIn, request: Request) -> dict[str, Any]:
    """Self-service eval: run the agent's golden cases against the live API, sign and return evidence."""
    try:
        package = load_package(_catalog_dir(), agent)
    except PackageError as exc:
        raise HTTPException(status_code=404, detail={"error": "agent_package_not_found", "message": str(exc)}) from exc
    team = _team_of(request)
    if team is not None and team != package["owner"]:
        raise HTTPException(status_code=403, detail={"error": "team_scope_denied", "owner": package["owner"]})
    evidence = _execute_eval(package, agent, request, body.harness_version)
    return {"agent": agent, "package_digest": package["package_digest"], "evals_digest": package["evals_digest"],
            "eval_result": evidence}


@app.get("/v1/agents/{agent}/package")
def get_agent_package(agent: str, request: Request) -> dict[str, Any]:
    """Read the editable package (prompt/skills) for the authoring UI; team-scoped."""
    try:
        package = load_package(_catalog_dir(), agent)
    except PackageError as exc:
        raise HTTPException(status_code=404, detail={"error": "agent_package_not_found", "message": str(exc)}) from exc
    team = _team_of(request)
    if team is not None and team != package["owner"]:
        raise HTTPException(status_code=403, detail={"error": "team_scope_denied", "owner": package["owner"]})
    return {
        "agent": package["agent"], "version": package["version"], "owner": package["owner"],
        "model": package["model"], "tools": package["tools"], "package_digest": package["package_digest"],
        "evals_digest": package["evals_digest"], "prompt": package["prompt"],
        "skills": [{"name": s["name"], "version": s["version"], "body": s["body"]} for s in package["skills"]],
    }


def _publish_to_docket(package: dict[str, Any], agent: str, eval_result: dict[str, Any], *,
                       git_commit: str | None, promote: bool, env: str, region: str,
                       canary_weight: int) -> dict[str, Any]:
    """Create the docket agent/version, validate the signed eval and optionally promote."""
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
        "manifest": manifest, "git_commit": git_commit,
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
    if promote and state not in {"candidate", "active"}:
        res = _docket_request("POST", f"/v1/agents/{tenant}/{agent}/versions/{semver}:promote", {
            "env": env, "region": region, "canary_weight": canary_weight,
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


def _pending_publish_response(row: sqlite3.Row) -> dict[str, Any]:
    return {
        "tenant": _docket_tenant(),
        "agent": row["agent"],
        "version": row["version"],
        "package_digest": row["package_digest"],
        "evals_digest": row["evals_digest"],
        "eval_success_rate": json.loads(row["eval_result_json"]).get("success_rate"),
        "eval_total_cases": json.loads(row["eval_result_json"]).get("total_cases"),
        "state": "draft",
        "promotion": None,
        "already_published": False,
        "agent_detail_state": None,
        "status": "onay_bekliyor",
        "approval_required": True,
        "promotion_id": row["promotion_id"],
        "requested_by": row["requested_by"],
    }


@app.post("/v1/agents/{agent}/publish")
def publish_agent(agent: str, body: PublishIn, request: Request) -> Any:
    """Publish a catalog package: drafts create a pending promotion approval; approve executes docket."""
    try:
        package = load_package(_catalog_dir(), agent)
    except PackageError as exc:
        raise HTTPException(status_code=404, detail={"error": "agent_package_not_found", "message": str(exc)}) from exc
    team = _team_of(request)
    if team is not None and team != package["owner"]:
        raise HTTPException(status_code=403, detail={"error": "team_scope_denied", "owner": package["owner"]})
    eval_result = body.eval_result
    required = {"suite", "success_rate", "total_cases", "dataset_hash", "harness_version", "started_at", "finished_at", "suites", "attestation", "package_digest"}
    missing = sorted(required - set(eval_result))
    if missing:
        raise HTTPException(status_code=422, detail={"error": "eval_evidence_incomplete", "missing": missing})
    if eval_result.get("package_digest") != package["package_digest"]:
        raise HTTPException(status_code=422, detail={"error": "eval_content_mismatch", "expected": package["package_digest"], "got": eval_result.get("package_digest")})
    manifest = docket_manifest(package, tenant=_docket_tenant())
    if eval_result.get("suite") != manifest["evals"]["suite"]:
        raise HTTPException(status_code=422, detail={"error": "eval_suite_mismatch", "expected": manifest["evals"]["suite"], "got": eval_result.get("suite")})

    if body.promote:
        claims = getattr(request.state, "token_claims", None) or {}
        requested_by = body.requested_by or claims.get("sub") or request.headers.get("x-user") or "platform-api"
        con = _connect()
        try:
            row = con.execute(
                "SELECT * FROM promotion WHERE agent=? AND version=? AND package_digest=? AND env=? AND status='onay_bekliyor' ORDER BY created_at DESC LIMIT 1",
                (agent, package["version"], package["package_digest"], body.env),
            ).fetchone()
            if row is None:
                pid = "prm_" + uuid.uuid4().hex[:12]
                con.execute(
                    """INSERT INTO promotion (promotion_id,agent,version,package_digest,evals_digest,eval_result_json,
                                              git_commit,env,region,canary_weight,team,requested_by,status,created_at)
                       VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                    (pid, agent, package["version"], package["package_digest"], package["evals_digest"],
                     json.dumps(eval_result, ensure_ascii=False), body.git_commit, body.env, body.region,
                     body.canary_weight, team, requested_by, "onay_bekliyor", time.time()),
                )
                con.commit()
                row = con.execute("SELECT * FROM promotion WHERE promotion_id=?", (pid,)).fetchone()
            return JSONResponse(status_code=202, content=_pending_publish_response(row))
        finally:
            con.close()

    return _publish_to_docket(package, agent, eval_result, git_commit=body.git_commit, promote=False,
                              env=body.env, region=body.region, canary_weight=body.canary_weight)


@app.get("/v1/promotions")
def list_promotions(request: Request, status: str | None = None, limit: int = 100) -> dict[str, Any]:
    team = _team_of(request)
    con = _connect()
    try:
        clauses, params = [], []
        if team is not None:
            clauses.append("team=?")
            params.append(team)
        if status:
            clauses.append("status=?")
            params.append(status)
        where = (" WHERE " + " AND ".join(clauses)) if clauses else ""
        rows = con.execute(
            f"SELECT * FROM promotion{where} ORDER BY created_at DESC LIMIT ?", (*params, max(1, min(limit, 200)))
        ).fetchall()
        return {"promotions": [_promotion_dict(r) for r in rows], "total": len(rows)}
    finally:
        con.close()


@app.get("/v1/promotions/{promotion_id}")
def get_promotion(promotion_id: str, request: Request) -> dict[str, Any]:
    team = _team_of(request)
    con = _connect()
    try:
        row = con.execute("SELECT * FROM promotion WHERE promotion_id=?", (promotion_id,)).fetchone()
        if row is None:
            raise HTTPException(status_code=404, detail={"error": "promotion_not_found"})
        if team is not None and row["team"] != team:
            raise HTTPException(status_code=403, detail={"error": "team_scope_denied"})
        return _promotion_dict(row)
    finally:
        con.close()


@app.post("/v1/promotions/{promotion_id}/approve")
def approve_promotion(promotion_id: str, body: PromotionDecisionIn, request: Request) -> dict[str, Any]:
    """Human approval gate: claim the pending promotion, then run the docket publish+promote."""
    team = _team_of(request)
    con = _connect()
    try:
        row = con.execute("SELECT * FROM promotion WHERE promotion_id=?", (promotion_id,)).fetchone()
        if row is None:
            raise HTTPException(status_code=404, detail={"error": "promotion_not_found"})
        if team is not None and row["team"] != team:
            raise HTTPException(status_code=403, detail={"error": "team_scope_denied"})
        claimed = con.execute(
            "UPDATE promotion SET status='onaylaniyor', approver=?, decided_at=? WHERE promotion_id=? AND status='onay_bekliyor'",
            (body.approver, time.time(), promotion_id),
        )
        if claimed.rowcount == 0:
            con.rollback()
            raise HTTPException(status_code=409, detail={"error": "promotion_not_pending", "status": row["status"]})
        con.commit()
    finally:
        con.close()
    try:
        package = load_package(_catalog_dir(), row["agent"])
        if package["package_digest"] != row["package_digest"]:
            raise HTTPException(status_code=409, detail={"error": "package_changed", "expected": row["package_digest"],
                                                        "current": package["package_digest"]})
        result = _publish_to_docket(package, row["agent"], json.loads(row["eval_result_json"]),
                                    git_commit=row["git_commit"], promote=True, env=row["env"],
                                    region=row["region"], canary_weight=row["canary_weight"])
    except Exception as exc:  # noqa: BLE001 - release the claim so a human can retry
        con = _connect()
        try:
            con.execute("UPDATE promotion SET status='onay_bekliyor', approver=NULL, decided_at=NULL WHERE promotion_id=? AND status='onaylaniyor'",
                        (promotion_id,))
            con.commit()
        finally:
            con.close()
        if isinstance(exc, HTTPException):
            raise
        raise HTTPException(status_code=500, detail={"error": "promotion_publish_failed", "message": str(exc)[:200]}) from exc
    con = _connect()
    try:
        con.execute("UPDATE promotion SET status='onaylandi', publish_result_json=?, decided_at=? WHERE promotion_id=?",
                    (json.dumps(result, ensure_ascii=False), time.time(), promotion_id))
        con.commit()
    finally:
        con.close()
    return {**result, "promotion_id": promotion_id, "approval_status": "onaylandi", "approved_by": body.approver}


@app.post("/v1/promotions/{promotion_id}/reject")
def reject_promotion(promotion_id: str, body: PromotionDecisionIn, request: Request) -> dict[str, Any]:
    team = _team_of(request)
    con = _connect()
    try:
        row = con.execute("SELECT * FROM promotion WHERE promotion_id=?", (promotion_id,)).fetchone()
        if row is None:
            raise HTTPException(status_code=404, detail={"error": "promotion_not_found"})
        if team is not None and row["team"] != team:
            raise HTTPException(status_code=403, detail={"error": "team_scope_denied"})
        claimed = con.execute(
            "UPDATE promotion SET status='reddedildi', approver=?, reason=?, decided_at=? WHERE promotion_id=? AND status='onay_bekliyor'",
            (body.approver, body.reason, time.time(), promotion_id),
        )
        if claimed.rowcount == 0:
            con.rollback()
            raise HTTPException(status_code=409, detail={"error": "promotion_not_pending", "status": row["status"]})
        con.commit()
        row = con.execute("SELECT * FROM promotion WHERE promotion_id=?", (promotion_id,)).fetchone()
        return _promotion_dict(row)
    finally:
        con.close()


def _submit_task(body: TaskIn, team: str | None) -> JSONResponse:
    """Create one task row (idempotent on request_no) and start its runtime worker."""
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
        chain = list(body.chain or [])
        if body.agent in chain:
            raise HTTPException(status_code=409, detail={"error": "a2a_cycle", "chain": chain + [body.agent]})
        if len(chain) >= 4:
            raise HTTPException(status_code=409, detail={"error": "a2a_depth_exceeded", "max_depth": 4})
        chain.append(body.agent)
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
                                 environment,pilot_group,status,created_at,updated_at,team,parent_trace_id,chain_json,
                                 session_id)
               VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
            (
                trace_id, trace_id, body.request_no, body.agent, version, package["package_digest"],
                body.input, json.dumps(body.caller, ensure_ascii=False), body.environment,
                body.pilot_group, "sirada", now, now, team, body.parent_trace_id,
                json.dumps(chain, ensure_ascii=False), body.session_id,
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
        "parent_trace_id": body.parent_trace_id,
        "chain": chain,
        "max_steps": 4,
        "session_id": body.session_id,
    }
    _update(trace_id, payload_json=json.dumps(payload, ensure_ascii=False))
    _enqueue_task(trace_id, trace_id, payload)
    return JSONResponse(status_code=201, content=_task_dict(row, replayed=False))


@app.post("/v1/tasks")
def create_task(body: TaskIn, request: Request) -> Any:
    claims = getattr(request.state, "token_claims", None) or {}
    if claims.get("agent") and claims["agent"] != body.agent:
        raise HTTPException(status_code=403, detail={"error": "agent_scope_denied", "agent": claims["agent"]})
    scopes = str(claims.get("scope") or "").split()
    if scopes and not any(s in {"tasks:create", "tasks:*", "*"} for s in scopes):
        raise HTTPException(status_code=403, detail={"error": "insufficient_scope", "required": "tasks:create"})
    if claims:
        body = body.model_copy(update={"caller": {
            "type": "on_behalf", "id": claims.get("sub"), "act": claims.get("act"), "agent": claims.get("agent"),
        }})
    return _submit_task(body, _team_of(request) or body.team)


class FlowRunIn(BaseModel):
    request_no: str
    input: str
    caller: dict[str, Any] = Field(default_factory=lambda: {"type": "employee", "id": "anonymous"})
    environment: str = "pilot"
    pilot_group: str | None = None
    session_id: str | None = None


FLOW_TERMINAL = {"tamamlandi", "basarisiz", "durduruldu", "iptal_edildi", "reddedildi"}


def _render_flow_input(template: str, original: str, prev: str, results: dict[str, str]) -> str:
    text = template.replace("{{input}}", original).replace("{{prev}}", prev)
    for step_id, value in results.items():
        text = text.replace("{{steps." + step_id + "}}", value or "")
    return text


def _ops_flow_status(trace_id: str, status: str) -> None:
    try:
        with httpx.Client(timeout=3.0) as client:
            client.post(_ops_url() + f"/v1/runs/{trace_id}:status", json={"status": status})
    except Exception:  # noqa: BLE001 - observability must not fail the flow
        pass


def _flow_worker(flow_task_id: str, trace_id: str, flow: dict[str, Any], body: dict[str, Any],
                 team: str | None) -> None:
    steps = {s["id"]: s for s in flow["steps"]}
    records: list[dict[str, Any]] = []
    results: dict[str, str] = {}
    current = flow["start"]
    prev = ""
    status: str | None = None
    result: str | None = None
    error: str | None = None
    run_steps = 0

    def save_steps() -> None:
        _update(flow_task_id, flow_steps_json=json.dumps(records, ensure_ascii=False))

    def parent_cancelled() -> bool:
        con = _connect()
        try:
            parent = con.execute("SELECT status FROM task WHERE task_id=?", (flow_task_id,)).fetchone()
        finally:
            con.close()
        return bool(parent and parent["status"] == "iptal_edildi")

    def cancel_child(child_id: str, child_trace: str) -> None:
        try:
            with httpx.Client(timeout=3.0) as client:
                client.post(_runtime_url() + f"/v1/runs/{child_trace}/cancel")
        except Exception:  # noqa: BLE001
            pass
        _update(child_id, status="iptal_edildi", error="flow_cancelled")

    while current != "end":
        step = steps[current]
        branches = step.get("parallel")
        needed = len(branches) if branches else 1
        if run_steps + needed > flow["max_steps"]:
            status, error = "basarisiz", "flow_max_steps_exceeded"
            break
        if parent_cancelled():
            status, error = "iptal_edildi", "flow_cancelled"
            break

        if branches:
            started: list[tuple[dict[str, Any], dict[str, Any], str, str]] = []
            start_failed = False
            for branch in branches:
                rendered = _render_flow_input(branch["input"], body["input"], prev, results)
                child_request = f"{flow_task_id}:{branch['id']}:{run_steps}"
                try:
                    response = _submit_task(TaskIn(
                        request_no=child_request, agent=branch["agent"], input=rendered,
                        caller=body["caller"], environment=body["environment"],
                        pilot_group=body["pilot_group"], parent_trace_id=trace_id,
                        session_id=body.get("session_id"),
                    ), team)
                    child = json.loads(response.body) if isinstance(response, JSONResponse) else response
                except Exception as exc:  # noqa: BLE001
                    records.append({"id": branch["id"], "agent": branch["agent"], "parent_step": step["id"],
                                    "status": "basarisiz", "task_id": None, "trace_id": None,
                                    "result": None, "error": str(exc)[:200]})
                    save_steps()
                    start_failed = True
                    break
                record = {"id": branch["id"], "agent": branch["agent"], "parent_step": step["id"],
                          "status": "calisiyor", "task_id": child["task_id"], "trace_id": child["trace_id"],
                          "result": None, "error": None}
                records.append(record)
                started.append((branch, record, child["task_id"], child["trace_id"]))
            save_steps()
            if start_failed:
                for _, record, child_id, child_trace in started:
                    cancel_child(child_id, child_trace)
                    record.update(status="iptal_edildi", error="flow_cancelled")
                save_steps()
                status, error = "basarisiz", f"flow_step_start_failed:{step['id']}"
                break

            pending_children = {child_id: (record, child_trace) for _, record, child_id, child_trace in started}
            cancelled = False
            step_deadline = time.time() + 120
            while pending_children and time.time() < step_deadline:
                con = _connect()
                parent = con.execute("SELECT status FROM task WHERE task_id=?", (flow_task_id,)).fetchone()
                child_ids = list(pending_children)
                rows = con.execute(
                    f"SELECT * FROM task WHERE task_id IN ({','.join('?' for _ in child_ids)})", child_ids
                ).fetchall()
                con.close()
                if parent and parent["status"] == "iptal_edildi":
                    for child_id, (record, child_trace) in pending_children.items():
                        cancel_child(child_id, child_trace)
                        record.update(status="iptal_edildi", error="flow_cancelled")
                    cancelled = True
                    break
                changed = False
                for row in rows:
                    info = pending_children.get(row["task_id"])
                    if info and row["status"] in FLOW_TERMINAL:
                        record = info[0]
                        record.update(status=row["status"], result=row["result"], error=row["error"])
                        pending_children.pop(row["task_id"])
                        changed = True
                if changed:
                    save_steps()
                if not pending_children:
                    break
                time.sleep(0.05)
            if cancelled:
                save_steps()
                status, error = "iptal_edildi", "flow_cancelled"
                break
            if pending_children:
                for record, _ in pending_children.values():
                    record.update(status="basarisiz", error="flow_step_timeout")
                save_steps()
                status, error = "basarisiz", f"flow_step_timeout:{step['id']}"
                break

            run_steps += len(branches)
            branch_records = [record for _, record, _, _ in started]
            for record in branch_records:
                if record["status"] == "tamamlandi":
                    results[record["id"]] = record["result"] or ""
            failures = [record for record in branch_records if record["status"] != "tamamlandi"]
            if not failures:
                prev = "\n".join(f"{record['id']}: {record['result'] or ''}" for record in branch_records)
                current = step["on_success"]
                if current == "end":
                    status, result = "tamamlandi", prev
                    break
                continue
            cancelled_branch = next((r for r in failures if r["status"] == "iptal_edildi"), None)
            if cancelled_branch is not None:
                status, error = "iptal_edildi", cancelled_branch["error"] or "step_cancelled"
                break
            target = step["on_failure"]
            if target == "end":
                first = failures[0]
                status, error = "basarisiz", first["error"] or f"step_{first['id']}_{first['status']}"
                break
            current = target
            continue

        rendered = _render_flow_input(step["input"], body["input"], prev, results)
        child_request = f"{flow_task_id}:{step['id']}:{run_steps}"
        try:
            response = _submit_task(TaskIn(
                request_no=child_request, agent=step["agent"], input=rendered,
                caller=body["caller"], environment=body["environment"],
                pilot_group=body["pilot_group"], parent_trace_id=trace_id,
                session_id=body.get("session_id"),
            ), team)
            child = json.loads(response.body) if isinstance(response, JSONResponse) else response
        except Exception as exc:  # noqa: BLE001
            records.append({"id": step["id"], "agent": step["agent"], "status": "basarisiz",
                            "task_id": None, "trace_id": None, "result": None, "error": str(exc)[:200]})
            save_steps()
            status, error = "basarisiz", f"flow_step_start_failed:{step['id']}"
            break
        child_id, child_trace = child["task_id"], child["trace_id"]
        record = {"id": step["id"], "agent": step["agent"], "status": "calisiyor",
                  "task_id": child_id, "trace_id": child_trace, "result": None, "error": None}
        records.append(record)
        save_steps()

        child_row = None
        cancelled = False
        step_deadline = time.time() + 120
        while time.time() < step_deadline:
            con = _connect()
            parent = con.execute("SELECT status FROM task WHERE task_id=?", (flow_task_id,)).fetchone()
            child_row = con.execute("SELECT * FROM task WHERE task_id=?", (child_id,)).fetchone()
            con.close()
            if parent and parent["status"] == "iptal_edildi":
                cancel_child(child_id, child_trace)
                record.update(status="iptal_edildi", error="flow_cancelled")
                cancelled = True
                break
            if child_row and child_row["status"] in FLOW_TERMINAL:
                break
            time.sleep(0.05)
        if cancelled:
            save_steps()
            status, error = "iptal_edildi", "flow_cancelled"
            break
        if child_row is None or child_row["status"] not in FLOW_TERMINAL:
            record.update(status="basarisiz", error="flow_step_timeout")
            save_steps()
            status, error = "basarisiz", f"flow_step_timeout:{step['id']}"
            break
        child_status = child_row["status"]
        child_result = child_row["result"]
        record.update(status=child_status, result=child_result, error=child_row["error"])
        save_steps()
        run_steps += 1
        if child_status == "tamamlandi":
            results[step["id"]] = child_result or ""
            prev = child_result or ""
            current = step["on_success"]
            if current == "end":
                status, result = "tamamlandi", child_result
                break
        else:
            if child_status == "iptal_edildi":
                status, error = "iptal_edildi", child_row["error"] or "step_cancelled"
                break
            target = step["on_failure"]
            if target == "end":
                status = "basarisiz"
                error = child_row["error"] or f"step_{step['id']}_{child_status}"
                break
            current = target

    if status is None:
        status, error = "basarisiz", error or "flow_failed"
    _update(flow_task_id, status=status, result=result, error=error, steps=run_steps,
            flow_steps_json=json.dumps(records, ensure_ascii=False))
    _ops_flow_status(trace_id, status)


@app.get("/v1/flows")
def list_flow_definitions(request: Request) -> dict[str, Any]:
    team = _team_of(request)
    try:
        flows = list_flows(_catalog_dir())
    except FlowError as exc:
        raise HTTPException(status_code=500, detail={"error": "flow_invalid", "message": str(exc)}) from exc
    if team is not None:
        flows = [f for f in flows if f["owner"] == team]
    return {"flows": [
        {"name": f["name"], "entry_agent": f["entry_agent"], "owner": f["owner"], "start": f["start"],
         "max_steps": f["max_steps"], "steps": f["steps"]}
        for f in flows
    ], "total": len(flows)}


@app.post("/v1/flows/{flow_name}/run", status_code=202)
def run_flow(flow_name: str, body: FlowRunIn, request: Request) -> Any:
    claims = getattr(request.state, "token_claims", None) or {}
    team = _team_of(request)
    try:
        flow = load_flow(_catalog_dir(), flow_name)
    except FlowError as exc:
        raise HTTPException(status_code=404, detail={"error": "flow_not_found", "message": str(exc)}) from exc
    if team is not None and team != flow["owner"]:
        raise HTTPException(status_code=403, detail={"error": "team_scope_denied", "owner": flow["owner"]})
    if claims.get("agent") and claims["agent"] not in {s["agent"] for s in flow["steps"]}:
        raise HTTPException(status_code=403, detail={"error": "agent_scope_denied", "agent": claims["agent"]})
    caller = body.caller
    if claims:
        caller = {"type": "on_behalf", "id": claims.get("sub"), "act": claims.get("act"), "agent": claims.get("agent")}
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
                    "SELECT COUNT(*) FROM task WHERE team=? AND status IN ('sirada','calisiyor')", (team,)
                ).fetchone()[0]
                if active >= quota:
                    raise HTTPException(status_code=429, detail={"error": "team_quota_exceeded", "team": team, "quota": quota})
        package = load_package(_catalog_dir(), flow["entry_agent"])
        trace_id = "tkp_" + uuid.uuid4().hex[:12]
        now = time.time()
        con.execute(
            """INSERT INTO task (task_id,trace_id,request_no,agent,version,package_digest,input,caller_json,
                                 environment,pilot_group,status,created_at,updated_at,team,parent_trace_id,chain_json,
                                 flow_name,flow_steps_json,session_id)
               VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
            (trace_id, trace_id, body.request_no, flow["entry_agent"], package["version"],
             package["package_digest"], body.input, json.dumps(caller, ensure_ascii=False),
             body.environment, body.pilot_group, "calisiyor", now, now, team, None,
             json.dumps([flow["entry_agent"]], ensure_ascii=False), flow["name"], "[]", body.session_id),
        )
        con.commit()
        row = con.execute("SELECT * FROM task WHERE task_id=?", (trace_id,)).fetchone()
    finally:
        con.close()

    try:
        with httpx.Client(timeout=3.0) as client:
            client.post(_ops_url() + "/v1/runs", json={
                "trace_id": trace_id, "parent_trace_id": None, "request_id": body.request_no,
                "agent": flow["entry_agent"], "version": package["version"],
                "package_digest": package["package_digest"], "environment": body.environment,
                "on_behalf": caller, "chain": [flow["entry_agent"]], "tainted": False, "status": "calisiyor",
            })
    except Exception:  # noqa: BLE001
        pass
    threading.Thread(
        target=_flow_worker,
        args=(trace_id, trace_id, flow, {"input": body.input, "caller": caller,
                                         "environment": body.environment, "pilot_group": body.pilot_group,
                                         "session_id": body.session_id}, team),
        daemon=True,
    ).start()
    return JSONResponse(status_code=202, content=_task_dict(row))


@app.get("/v1/queue")
def get_queue(request: Request) -> dict[str, Any]:
    team = _team_of(request)
    snapshot = _queue_snapshot()
    with _QUEUE_LOCK:
        positions = {item[0]: index + 1 for index, item in enumerate(_PENDING)}
    con = _connect()
    try:
        if team is None:
            rows = con.execute("SELECT * FROM task WHERE status='sirada' ORDER BY created_at ASC").fetchall()
        else:
            rows = con.execute(
                "SELECT * FROM task WHERE status='sirada' AND team=? ORDER BY created_at ASC", (team,)
            ).fetchall()
        tasks = [
            {"task_id": row["task_id"], "trace_id": row["trace_id"], "request_no": row["request_no"],
             "agent": row["agent"], "team": row["team"], "position": positions.get(row["task_id"]),
             "created_at": row["created_at"]}
            for row in rows
        ]
        return {**snapshot, "tasks": tasks, "total": len(tasks)}
    finally:
        con.close()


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
        if row["status"] == "onaylaniyor":
            raise HTTPException(status_code=409, detail={"error": "approval_in_progress"})
        if row["status"] != "onay_bekliyor":
            raise HTTPException(status_code=409, detail={"error": "task_not_waiting_for_approval", "status": row["status"]})
        claimed = con.execute(
            "UPDATE task SET status='onaylaniyor', updated_at=? WHERE task_id=? AND status='onay_bekliyor'",
            (time.time(), row["task_id"]),
        ).rowcount
        con.commit()
        if claimed != 1:
            raise HTTPException(status_code=409, detail={"error": "approval_in_progress"})
        approval = json.loads(row["approval_json"] or "{}")
        if not approval.get("tool"):
            con.execute("UPDATE task SET status='onay_bekliyor' WHERE task_id=? AND status='onaylaniyor'", (row["task_id"],))
            con.commit()
            raise HTTPException(status_code=409, detail={"error": "approval_missing_tool"})

        def release_claim() -> None:
            con.execute("UPDATE task SET status='onay_bekliyor', updated_at=? WHERE task_id=? AND status='onaylaniyor'",
                        (time.time(), row["task_id"]))
            con.commit()

        try:
            docket_approval_id = _docket_runtime_approval(row, approval, body.approver, "approve")
            gateway_body: dict[str, Any] = {
                "trace_id": row["trace_id"], "tool": approval["tool"],
                "args": approval.get("args") or {}, "approved_by": body.approver, "single_use": True,
            }
            if docket_approval_id:
                gateway_body["docket_approval_id"] = docket_approval_id
            try:
                with httpx.Client(timeout=5.0) as client:
                    gres = client.post(
                        _gateway_url() + "/v1/approvals",
                        json=gateway_body,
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
            if docket_approval_id:
                approval["docket_approval_id"] = docket_approval_id
            con.execute(
                "UPDATE task SET status='calisiyor', approval_json=?, updated_at=? WHERE task_id=?",
                (json.dumps(approval, ensure_ascii=False), time.time(), row["task_id"]),
            )
            con.commit()
            fresh = con.execute("SELECT * FROM task WHERE task_id=?", (row["task_id"],)).fetchone()
            task_id_value, trace_value = row["task_id"], row["trace_id"]
            result = _task_dict(fresh)
        except HTTPException:
            release_claim()
            raise
        except Exception:
            release_claim()
            raise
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
        if row["status"] == "onaylaniyor":
            raise HTTPException(status_code=409, detail={"error": "approval_in_progress"})
        if row["status"] != "onay_bekliyor":
            raise HTTPException(status_code=409, detail={"error": "task_not_waiting_for_approval", "status": row["status"]})
        claimed = con.execute(
            "UPDATE task SET status='onaylaniyor', updated_at=? WHERE task_id=? AND status='onay_bekliyor'",
            (time.time(), row["task_id"]),
        ).rowcount
        con.commit()
        if claimed != 1:
            raise HTTPException(status_code=409, detail={"error": "approval_in_progress"})
        try:
            with httpx.Client(timeout=5.0) as client:
                client.post(_runtime_url() + f"/v1/runs/{row['trace_id']}/cancel")
        except Exception:  # noqa: BLE001
            pass
        approval = json.loads(row["approval_json"] or "{}")
        approval.update({"denied_by": body.approver, "reason": body.reason or "insan reddetti"})
        try:
            docket_deny_id = _docket_runtime_approval(row, approval, body.approver, "deny", body.reason)
            if docket_deny_id:
                approval["docket_approval_id"] = docket_deny_id
        except HTTPException as exc:
            approval["docket_deny_error"] = exc.detail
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


class TokenExchangeIn(BaseModel):
    subject_token: str = Field(min_length=1)
    audience: str = Field(min_length=1)
    scope: str = ""
    agent: str | None = None


def _b64url(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def _jwt_sign(claims: dict[str, Any], key: str) -> str:
    header = _b64url(json.dumps({"alg": "HS256", "typ": "JWT"}, separators=(",", ":")).encode())
    payload = _b64url(json.dumps(claims, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode())
    signing_input = f"{header}.{payload}".encode("ascii")
    sig = _b64url(hmac.new(key.encode("utf-8"), signing_input, hashlib.sha256).digest())
    return f"{header}.{payload}.{sig}"


def _jwt_verify(token: str, key: str) -> dict[str, Any]:
    try:
        header_b64, payload_b64, sig = token.split(".")
        expected = _b64url(hmac.new(key.encode("utf-8"), f"{header_b64}.{payload_b64}".encode("ascii"), hashlib.sha256).digest())
        if not hmac.compare_digest(sig, expected):
            raise ValueError("signature")
        payload = json.loads(base64.urlsafe_b64decode(payload_b64 + "=" * (-len(payload_b64) % 4)))
        if int(payload.get("exp", 0)) < int(time.time()):
            raise ValueError("expired")
        return payload
    except Exception as exc:  # noqa: BLE001
        raise HTTPException(status_code=401, detail={"error": "invalid_token", "message": str(exc)[:120]}) from exc


@app.post("/v1/tokens/exchange")
def token_exchange(body: TokenExchangeIn) -> dict[str, Any]:
    """RFC 8693-shaped token exchange: subject token -> short-lived audience-scoped JWT."""
    key = os.environ.get("TOKEN_EXCHANGE_KEY", "")
    if not key:
        raise HTTPException(status_code=503, detail={"error": "token_exchange_not_configured"})
    teams: dict[str, dict[str, Any]] = {}
    if os.environ.get("PLATFORM_API_TOKENS"):
        try:
            teams = json.loads(os.environ["PLATFORM_API_TOKENS"])
        except ValueError as exc:
            raise HTTPException(status_code=503, detail={"error": "invalid_tokens_config"}) from exc
    spec = teams.get(body.subject_token) if isinstance(teams, dict) else None
    if isinstance(spec, dict):
        team, subject = str(spec.get("team") or ""), f"team:{spec.get('team')}"
    elif os.environ.get("PLATFORM_API_TOKEN") and hmac.compare_digest(body.subject_token, os.environ["PLATFORM_API_TOKEN"]):
        team, subject = "default", "platform-user"
    else:
        raise HTTPException(status_code=401, detail={"error": "invalid_subject_token"})
    now = int(time.time())
    claims = {"iss": "platform-api", "sub": subject, "aud": body.audience, "scope": body.scope,
              "team": team, "agent": body.agent, "iat": now, "exp": now + 300,
              "jti": uuid.uuid4().hex, "act": {"sub": "platform-api"}}
    return {"access_token": _jwt_sign(claims, key), "issued_token_type": "urn:ietf:params:oauth:token-type:jwt",
            "token_type": "Bearer", "expires_in": 300, "scope": body.scope}


@app.post("/v1/tokens/verify")
def token_verify(body: dict[str, Any]) -> dict[str, Any]:
    key = os.environ.get("TOKEN_EXCHANGE_KEY", "")
    if not key:
        raise HTTPException(status_code=503, detail={"error": "token_exchange_not_configured"})
    token = str(body.get("token") or "")
    return {"claims": _jwt_verify(token, key)}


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


@app.on_event("startup")
def _recover_queued_tasks() -> None:
    """Requeue tasks left in `sirada` with a persisted payload after a restart."""
    con = _connect()
    try:
        rows = con.execute(
            "SELECT task_id, trace_id, payload_json FROM task WHERE status='sirada' AND payload_json IS NOT NULL "
            "ORDER BY created_at ASC"
        ).fetchall()
    finally:
        con.close()
    for row in rows:
        try:
            payload = json.loads(row["payload_json"])
        except (TypeError, ValueError):
            continue
        if isinstance(payload, dict):
            _enqueue_task(row["task_id"], row["trace_id"], payload)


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
    con = _connect()
    try:
        children_rows = con.execute("SELECT * FROM task WHERE parent_trace_id=?", (trace_id,)).fetchall()
        children = [_task_dict(r) for r in children_rows if _can_see(r, request)]
    finally:
        con.close()
    for child in children:
        try:
            cres = httpx.get(_ops_url() + f"/v1/runs/{child['trace_id']}", timeout=3.0)
            if cres.status_code == 200:
                child["spans"] = cres.json().get("spans", [])
        except Exception:  # noqa: BLE001 - child trace is best-effort
            pass
    return {
        "trace_id": trace_id, "available": True, "spans": data.get("spans", []),
        "duration_ms": data.get("duration_ms"), "tokens": data.get("tokens"), "cost_usd": data.get("cost_usd"),
        "children": children,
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
