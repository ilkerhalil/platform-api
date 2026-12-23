"""The identity provider, docket and runtime-controller, faked at the HTTP boundary."""

import asyncio
import json
import socket
import threading
import time
from contextlib import contextmanager
from typing import Any

import jwt
import uvicorn
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, Response
from jwt.algorithms import RSAAlgorithm

DIGEST = "sha256:" + "a" * 64

# The shape of agent-catalog's tools/*.yaml.
TOOLS = {
    "card.create_installment": """
name: card.create_installment
description: splits a charge into instalments
kind: write
acts_as: user
data_class: personal
required_scopes: [cards:write]
untrusted_output: false
reversible: false
response_fields: [installment_id]
summary_template: "{amount} TL, {installments} instalments"
input_schema:
  type: object
  additionalProperties: false
  required: [amount, installments]
  properties:
    amount: {type: number, exclusiveMinimum: 0}
    installments: {type: integer, minimum: 2, maximum: 12}
""",
    "note.add": """
name: note.add
description: adds a note to a card
kind: write
acts_as: user
data_class: personal
required_scopes: []
untrusted_output: false
reversible: true
response_fields: [note_id]
summary_template: "Note: {text}"
input_schema:
  type: object
  properties:
    text: {type: string}
""",
    "kb.search": """
name: kb.search
description: searches rules
kind: read
data_class: internal
required_scopes: [kb:read]
untrusted_output: false
reversible: true
response_fields: [results]
input_schema: {type: object}
""",
}


class World:
    """What the fakes know; tests change it and read what arrived."""

    def __init__(self, idp_public_key: Any) -> None:
        self.idp_jwk = {**json.loads(RSAAlgorithm.to_jwk(idp_public_key)), "kid": "idp-1"}
        self.reset()

    def reset(self) -> None:
        self.manifest: dict[str, Any] = {
            "package_digest": DIGEST,
            "model_policy": {"budget_usd_per_task": 0.5},
        }
        self.version = "1.2.0"
        self.frozen: set[str] = set()
        self.resolve_delay = 0.0
        self.resolves: list[dict[str, Any]] = []
        self.resolve_error: tuple[int, str] | None = None
        self.docket_calls: list[dict[str, Any]] = []
        self.docket_answer: tuple[int, dict[str, Any]] | None = None
        self.boxes: dict[str, dict[str, Any]] = {}
        self.created: list[str] = []
        self.requests: dict[str, dict[str, Any]] = {}
        self.deleted: list[str] = []
        self.create_status = 201
        self.scores: list[dict[str, Any]] = []
        self.score_status = 200
        self.score_delay = 0.0
        # step_id -> (name, {part: items}), in the order the box wrote them
        self.steps: dict[str, tuple[str, dict[str, list[Any]]]] = {}
        self.reads: list[dict[str, str]] = []
        self.content_status = 200
        self.agents: list[dict[str, Any]] = []
        self.details: dict[str, dict[str, Any]] = {}


def fake_app(world: World) -> FastAPI:
    app = FastAPI()

    @app.get("/idp/jwks.json")
    def jwks() -> dict[str, Any]:
        return {"keys": [world.idp_jwk]}

    @app.api_route("/v1/agents{path:path}", methods=["GET", "POST"])
    @app.get("/v1/decisions")
    def docket(request: Request, path: str = "") -> Response:
        token = request.headers["authorization"].removeprefix("Bearer ")
        call = {
            "method": request.method,
            "path": request.url.path,
            "params": dict(request.query_params),
            "claims": jwt.decode(token, options={"verify_signature": False}),
            "token": token,
        }
        if path.endswith("/resolve"):
            tenant, agent = path.split("/")[1:3]
            world.resolves.append(call)
            frozen = agent in world.frozen
            time.sleep(world.resolve_delay)
            if world.resolve_error:
                status, code = world.resolve_error
                return JSONResponse({"error": code, "message": code}, status)
            if frozen:
                return JSONResponse({"error": "agent_frozen", "message": "frozen"}, 423)
            if agent == "unknown-agent":
                return JSONResponse({"error": "agent_not_found", "message": "not registered"}, 404)
            return JSONResponse(
                {
                    "agent": agent,
                    "tenant": tenant,
                    "version": world.version,
                    "manifest": world.manifest,
                }
            )
        world.docket_calls.append(call)
        if path == "" and request.url.path == "/v1/agents":
            offset, limit = int(call["params"]["offset"]), int(call["params"]["limit"])
            page = world.agents[offset : offset + limit]
            if world.docket_answer is None and world.agents:
                return JSONResponse({"agents": page, "total": len(world.agents)})
        if request.method == "GET" and path.count("/") == 2 and world.details:
            name = path.split("/")[2]
            if name in world.details:
                return JSONResponse(world.details[name])
        if world.docket_answer:
            return JSONResponse(world.docket_answer[1], world.docket_answer[0])
        if path.endswith(":freeze"):
            world.frozen.add(path.split("/")[2].removesuffix(":freeze"))
        return JSONResponse({"ok": True, "path": request.url.path})

    @app.get("/v1/runs/{run_id}/steps{rest:path}")
    def content(run_id: str, rest: str, request: Request) -> Response:
        headers = request.headers
        world.reads.append(
            {
                "path": f"{run_id}{rest}",
                "token": headers.get("authorization", ""),
                "reason": headers.get("x-read-reason", ""),
            }
        )
        if world.content_status != 200:
            return Response(status_code=world.content_status)
        claims = jwt.decode(
            headers["authorization"].removeprefix("Bearer "), options={"verify_signature": False}
        )
        if "content_reader" not in claims["roles"]:
            return Response(status_code=403)
        if not world.steps:
            return Response(status_code=404)
        if not rest:
            steps = [
                {
                    "step_id": step_id,
                    "name": name,
                    "parts": list(parts),
                    "kind": "tool" if "arguments" in parts else "model",
                    "created_at": f"{number:04}",
                }
                for number, (step_id, (name, parts)) in enumerate(world.steps.items())
            ]
            return JSONResponse({"steps": steps})
        step_id, part = rest.strip("/").split("/")
        return JSONResponse({"items": world.steps[step_id][1][part]})

    @app.post("/api/public/scores")
    async def score(request: Request) -> Response:
        await asyncio.sleep(world.score_delay)
        body = await request.json()
        world.scores.append({**body, "auth": request.headers.get("authorization", "")})
        return Response(status_code=world.score_status)

    @app.post("/v1/boxes")
    async def create_box(request: Request) -> Response:
        body = await request.json()
        run_id = body["run_id"]
        if world.create_status >= 400:
            return Response(status_code=world.create_status)
        if run_id in world.boxes and world.requests[run_id]["attempt"] == body["attempt"]:
            return JSONResponse(world.boxes[run_id], 200)
        world.created.append(run_id)
        world.requests[run_id] = body
        world.boxes[run_id] = {"run_id": run_id, "phase": "running"}
        return JSONResponse(world.boxes[run_id], 201)

    @app.get("/v1/boxes/{run_id}")
    def get_box(run_id: str) -> Response:
        box = world.boxes.get(run_id)
        return JSONResponse(box) if box else Response(status_code=404)

    @app.delete("/v1/boxes/{run_id}")
    def delete_box(run_id: str) -> Response:
        world.deleted.append(run_id)
        world.boxes.pop(run_id, None)
        return Response(status_code=204)

    return app


@contextmanager
def serve(app: FastAPI) -> Any:
    """Run an app on a free port in a thread; yield its base URL."""
    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    server = uvicorn.Server(uvicorn.Config(app, log_level="warning", timeout_graceful_shutdown=1))
    thread = threading.Thread(target=server.run, kwargs={"sockets": [sock]}, daemon=True)
    thread.start()
    deadline = time.time() + 15
    while not server.started:
        assert thread.is_alive() and time.time() < deadline, "server did not start"
        time.sleep(0.02)
    try:
        yield f"http://127.0.0.1:{sock.getsockname()[1]}"
    finally:
        server.should_exit = True
        thread.join(10)
        sock.close()
