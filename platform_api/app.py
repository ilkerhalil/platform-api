"""platform-api stage 1: invoke one agent, ask status, cancel.

A task row owns a trace_id (takip_no).  Same `request_no` twice returns the
same task and never starts a second run.  The worker calls agent-runtime; the
runtime in turn talks only to agent-gateway.  The console calls this API only.
"""

from __future__ import annotations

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
    "durduruldu": "FAILED",
    "basarisiz": "FAILED",
}
TERMINAL = {"tamamlandi", "basarisiz", "durduruldu", "iptal_edildi", "onay_bekliyor"}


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
            updated_at REAL NOT NULL
        );
        """
    )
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


class TaskIn(BaseModel):
    request_no: str
    agent: str
    input: str
    caller: dict[str, Any] = Field(default_factory=lambda: {"type": "employee", "id": "anonymous"})
    environment: str = "pilot"
    pilot_group: str | None = None
    version: str | None = None


def _docket_check(agent: str) -> str | None:
    """Optional: fail-closed if an active docket version cannot be resolved."""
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


def _run_worker(task_id: str, trace_id: str, payload: dict[str, Any]) -> None:
    base = _runtime_url()
    try:
        with httpx.Client(timeout=10.0) as client:
            res = client.post(base + "/v1/runs", json=payload)
        if res.status_code not in (200, 202):
            _update(task_id, status="basarisiz", error=f"runtime {res.status_code}: {res.text[:200]}")
            return
        deadline = time.time() + 60
        while time.time() < deadline:
            con = _connect()
            row = con.execute("SELECT status FROM task WHERE task_id=?", (task_id,)).fetchone()
            con.close()
            if row and row["status"] == "iptal_edildi":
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
    except Exception as exc:  # noqa: BLE001
        _update(task_id, status="basarisiz", error=str(exc)[:300])


@app.middleware("http")
async def _token_gate(request: Request, call_next: Any) -> Any:
    token = os.environ.get("PLATFORM_API_TOKEN", "")
    if token and request.url.path.startswith("/v1") and request.method != "OPTIONS":
        if request.headers.get("authorization") != f"Bearer {token}":
            return JSONResponse(status_code=401, content={"error": "unauthorized"})
    return await call_next(request)


@app.get("/healthz")
def healthz() -> dict[str, str]:
    return {"status": "ok"}


@app.post("/v1/tasks")
def create_task(body: TaskIn) -> Any:
    con = _connect()
    try:
        existing = con.execute("SELECT * FROM task WHERE request_no=?", (body.request_no,)).fetchone()
        if existing:
            return JSONResponse(status_code=200, content=_task_dict(existing, replayed=True))
        try:
            package = load_package(_catalog_dir(), body.agent)
        except PackageError as exc:
            raise HTTPException(status_code=404, detail={"error": "agent_package_not_found", "message": str(exc)}) from exc
        version = package["version"]
        docket_version = _docket_check(body.agent)
        if docket_version:
            version = docket_version
        trace_id = "tkp_" + uuid.uuid4().hex[:12]
        now = time.time()
        con.execute(
            """INSERT INTO task (task_id,trace_id,request_no,agent,version,package_digest,input,caller_json,
                                 environment,pilot_group,status,created_at,updated_at)
               VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)""",
            (
                trace_id, trace_id, body.request_no, body.agent, version, package["package_digest"],
                body.input, json.dumps(body.caller, ensure_ascii=False), body.environment,
                body.pilot_group, "sirada", now, now,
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
def list_tasks(limit: int = 50) -> dict[str, Any]:
    limit = max(1, min(limit, 200))
    con = _connect()
    try:
        rows = con.execute("SELECT * FROM task ORDER BY created_at DESC LIMIT ?", (limit,)).fetchall()
        return {"tasks": [_task_dict(r) for r in rows], "total": len(rows)}
    finally:
        con.close()


@app.get("/v1/tasks/{task_id}")
def get_task(task_id: str) -> Any:
    con = _connect()
    try:
        row = con.execute("SELECT * FROM task WHERE task_id=? OR trace_id=?", (task_id, task_id)).fetchone()
        if row is None:
            raise HTTPException(status_code=404, detail={"error": "task_not_found", "task_id": task_id})
        return _task_dict(row)
    finally:
        con.close()


@app.post("/v1/tasks/{task_id}/cancel")
def cancel_task(task_id: str) -> Any:
    con = _connect()
    try:
        row = con.execute("SELECT * FROM task WHERE task_id=? OR trace_id=?", (task_id, task_id)).fetchone()
        if row is None:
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
