"""The few GitHub REST calls that turn files into a pull request. No merging, ever."""

import base64
from pathlib import Path
from typing import Any

import httpx

from platform_api.errors import ApiError

_DOWN = ApiError(503, "catalog_unavailable", "the catalog repository cannot be reached")


class Repository:
    def __init__(self, url: str, repo: str | None, token_file: Path | None) -> None:
        self._repo = repo
        self._token_file = token_file
        self._http = httpx.AsyncClient(base_url=url, timeout=20)

    async def close(self) -> None:
        await self._http.aclose()

    async def _call(
        self, method: str, path: str, *, ok: tuple[int, ...] = (200, 201), **kwargs: Any
    ) -> httpx.Response:
        if not self._repo or not self._token_file:
            raise ApiError(503, "catalog_not_configured", "no catalog repository is set")
        try:
            token = self._token_file.read_text(encoding="utf-8").strip()
            response = await self._http.request(
                method,
                f"/repos/{self._repo}/{path}",
                headers={
                    "Authorization": f"Bearer {token}",
                    "Accept": "application/vnd.github+json",
                },
                **kwargs,
            )
        except (OSError, httpx.HTTPError) as exc:
            raise _DOWN from exc
        if response.status_code not in ok:
            raise _DOWN
        return response

    async def _get(self, path: str, **params: str) -> Any:
        return (await self._call("GET", path, params=params)).json()

    async def head(self, branch: str) -> str:
        sha: str = (await self._get(f"git/ref/heads/{branch}"))["object"]["sha"]
        return sha

    async def tree(self, commit: str) -> dict[str, tuple[str, str]]:
        """path -> (mode, sha) of everything in a commit."""
        found = await self._get(f"git/trees/{commit}", recursive="1")
        if found.get("truncated"):
            raise _DOWN  # a partial list could hide a link
        return {e["path"]: (e["mode"], e["sha"]) for e in found["tree"]}

    async def blob(self, sha: str) -> str:
        content = (await self._get(f"git/blobs/{sha}"))["content"]
        return base64.b64decode(content).decode(errors="replace")

    async def commit_branch(
        self, branch: str, base: str, files: dict[str, str], message: str
    ) -> None:
        """One commit on a new branch. A branch left by an earlier attempt is kept as it is."""
        tree = [
            {"path": path, "mode": "100644", "type": "blob", "content": content}
            for path, content in sorted(files.items())
        ]
        made = await self._call("POST", "git/trees", json={"base_tree": base, "tree": tree})
        commit = await self._call(
            "POST",
            "git/commits",
            json={"message": message, "tree": made.json()["sha"], "parents": [base]},
        )
        await self._call(
            "POST",
            "git/refs",
            ok=(201, 422),
            json={"ref": f"refs/heads/{branch}", "sha": commit.json()["sha"]},
        )

    async def open_pull(self, branch: str, base: str, title: str, body: str) -> tuple[int, str]:
        response = await self._call(
            "POST",
            "pulls",
            ok=(201, 422),
            json={"title": title, "head": branch, "base": base, "body": body},
        )
        if response.status_code == 201:
            pull = response.json()
        else:  # an earlier attempt opened it
            assert self._repo
            head = f"{self._repo.split('/')[0]}:{branch}"
            found = await self._get("pulls", head=head, state="all")
            if not found:
                raise _DOWN
            pull = found[0]
        return pull["number"], pull["html_url"]

    async def pull(self, number: int) -> tuple[str, list[dict[str, Any]]]:
        """(open|merged|closed, the CI checks of its head)."""
        pull = await self._get(f"pulls/{number}")
        status = "merged" if pull.get("merged") else str(pull["state"])
        runs = await self._get(f"commits/{pull['head']['sha']}/check-runs", per_page="100")
        checks = [
            {
                "name": run["name"],
                "status": run.get("conclusion") or run["status"],
                "url": run.get("html_url"),
            }
            for run in runs["check_runs"]
        ]
        return status, checks
