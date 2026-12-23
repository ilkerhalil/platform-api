"""The parts of the GitHub REST API platform-api uses, with the branch and path rules of the
console credential: branches console/*, files of one agent, no merge."""

import base64
import hashlib
from typing import Any

from fastapi import FastAPI, Request, Response
from fastapi.responses import JSONResponse

TOKEN = "test-catalog-token"


class GitHub:
    def __init__(self, files: dict[str, str], links: tuple[str, ...] = ()) -> None:
        self.files = files
        self.links = links
        self.trees: dict[str, dict[str, str]] = {}
        self.commits: dict[str, str] = {}  # commit -> tree
        self.branches: dict[str, str] = {}
        self.pulls: list[dict[str, Any]] = []
        self.checks: list[dict[str, Any]] = []
        self.violations: list[str] = []

    def app(self) -> FastAPI:
        app = FastAPI()
        repo = "/repos/acme/agent-catalog"

        @app.middleware("http")
        async def guard(request: Request, call_next: Any) -> Response:
            if request.headers.get("authorization") != f"Bearer {TOKEN}":
                return Response(status_code=401)
            if request.method not in ("GET", "POST") or "merge" in request.url.path:
                self.violations.append(f"{request.method} {request.url.path}")
                return Response(status_code=403)
            response: Response = await call_next(request)
            return response

        def sha(value: str) -> str:
            return hashlib.sha1(value.encode()).hexdigest()

        @app.get(repo + "/git/ref/heads/main")
        def head() -> Any:
            return {"object": {"sha": "main-commit"}}

        @app.get(repo + "/git/trees/{commit}")
        def tree(commit: str) -> Any:
            entries = [{"path": p, "mode": "100644", "sha": sha(p)} for p in self.files]
            entries += [{"path": p, "mode": "120000", "sha": sha(p)} for p in self.links]
            return {"tree": entries, "truncated": False}

        @app.get(repo + "/git/blobs/{blob}")
        def blob(blob: str) -> Any:
            content = next(c for p, c in self.files.items() if sha(p) == blob)
            return {"content": base64.b64encode(content.encode()).decode()}

        @app.post(repo + "/git/trees", status_code=201)
        async def make_tree(request: Request) -> Any:
            body = await request.json()
            files = {e["path"]: e["content"] for e in body["tree"]}
            for path, entry in zip(files, body["tree"], strict=True):
                agent_file = path.split("/")[0] in ("agents", "evals") and ".." not in path
                if not agent_file or path.endswith("agent.py") or entry["mode"] != "100644":
                    self.violations.append(f"tree {path}")
            name = sha(repr(sorted(files.items())))
            self.trees[name] = files
            return {"sha": name}

        @app.post(repo + "/git/commits", status_code=201)
        async def commit(request: Request) -> Any:
            body = await request.json()
            name = sha(f"commit {body['tree']}")
            self.commits[name] = body["tree"]
            return {"sha": name}

        @app.post(repo + "/git/refs", status_code=201)
        async def ref(request: Request, response: Response) -> Any:
            body = await request.json()
            branch = body["ref"].removeprefix("refs/heads/")
            if not branch.startswith("console/"):
                self.violations.append(f"ref {branch}")
                return JSONResponse({}, 403)
            if branch in self.branches:
                return JSONResponse({}, 422)
            self.branches[branch] = body["sha"]
            return {}

        @app.post(repo + "/pulls", status_code=201)
        async def open_pull(request: Request) -> Any:
            body = await request.json()
            if any(p["head"]["ref"] == body["head"] for p in self.pulls):
                return JSONResponse({}, 422)
            number = len(self.pulls) + 1
            pull = {
                "number": number,
                "html_url": f"https://github.test/pull/{number}",
                "state": "open",
                "merged": False,
                "head": {"ref": body["head"], "sha": self.branches[body["head"]]},
                "title": body["title"],
                "body": body["body"],
                "base": body["base"],
            }
            self.pulls.append(pull)
            return pull

        @app.get(repo + "/pulls/{number}")
        def get_pull(number: int) -> Any:
            return self.pulls[number - 1]

        @app.get(repo + "/commits/{commit}/check-runs")
        def check_runs(commit: str) -> Any:
            return {"check_runs": self.checks}

        return app

    def proposed(self, number: int) -> dict[str, str]:
        return self.trees[self.commits[self.pulls[number - 1]["head"]["sha"]]]
