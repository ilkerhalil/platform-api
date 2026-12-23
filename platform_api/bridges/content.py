"""The content store (OPS-08), read as the person who asks. It checks the role and records reads."""

import json
from typing import Any
from urllib.parse import quote

import httpx

from platform_api.errors import ApiError

_DOWN = ApiError(503, "content_store_unavailable", "the content store cannot be reached")


def _text(item: Any) -> str:
    """The readable part of a message, content block or tool result, whatever shape it has."""
    if isinstance(item, str):
        return item
    if isinstance(item, list):
        return "\n".join(filter(None, map(_text, item)))
    if isinstance(item, dict):
        for key in ("content", "text"):
            if key in item:
                return _text(item[key])
    return "" if item is None else json.dumps(item, ensure_ascii=False)


class ContentStore:
    def __init__(self, url: str | None) -> None:
        self._http = httpx.AsyncClient(base_url=url, timeout=10) if url else None

    async def close(self) -> None:
        if self._http:
            await self._http.aclose()

    async def _get(self, path: str, headers: dict[str, str]) -> dict[str, Any]:
        if self._http is None:
            raise _DOWN
        try:
            response = await self._http.get(path, headers=headers)
        except httpx.HTTPError as exc:
            raise _DOWN from exc
        if response.status_code == 403:
            raise ApiError(403, "forbidden", "the role content_reader is required")
        if response.status_code == 404:
            raise ApiError(404, "content_not_found", "no content for this run")
        if response.status_code != 200:
            # A 401 too: we accepted the token, so the store is set up differently.
            raise _DOWN
        body: dict[str, Any] = response.json()
        return body

    async def conversation(self, run_id: str, headers: dict[str, str]) -> dict[str, Any]:
        """The first question, what the tools returned and the last answer of a run."""
        base = f"/v1/runs/{quote(run_id, safe='')}/steps"
        steps = (await self._get(base, headers))["steps"]

        async def items(step: dict[str, Any], part: str) -> list[Any]:
            path = f"{base}/{quote(step['step_id'], safe='')}/{part}"
            found: list[Any] = (await self._get(path, headers))["items"]
            return found

        question = answer = None
        first = next((s for s in steps if "input" in s["parts"]), None)
        if first:
            messages = await items(first, "input")
            asked = [
                m
                for m in messages
                if isinstance(m, dict) and (m.get("role") or m.get("type")) in ("user", "human")
            ]
            if asked or messages:
                question = _text((asked or messages)[-1])
        sources = [
            {"title": step["name"], "text": _text(await items(step, "result"))}
            for step in steps
            if "result" in step["parts"]
        ]
        last = next((s for s in reversed(steps) if "output" in s["parts"]), None)
        if last:
            answer = _text(await items(last, "output"))
        return {"question": question, "sources": sources, "answer": answer}
