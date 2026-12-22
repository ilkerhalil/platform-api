"""The identity provider, docket and runtime-controller, faked at the HTTP boundary."""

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
        if world.docket_answer:
            return JSONResponse(world.docket_answer[1], world.docket_answer[0])
        if path.endswith(":freeze"):
            world.frozen.add(path.split("/")[2].removesuffix(":freeze"))
        return JSONResponse({"ok": True, "path": request.url.path})

    @app.post("/v1/boxes")
    async def create_box(request: Request) -> Response:
        body = await request.json()
        run_id = body["run_id"]
        if world.create_status >= 400:
            return Response(status_code=world.create_status)
        if run_id in world.boxes:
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
