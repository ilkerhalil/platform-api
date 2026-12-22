"""runtime-controller: the only thing that starts or closes a box."""

import logging
from typing import Any

import httpx
import platform_contracts

log = logging.getLogger(__name__)


class RuntimeUnavailable(Exception):
    """No answer or a server error: the state of the box is unknown."""


class RuntimeRejected(Exception):
    """The controller refused the request; repeating it cannot help."""


class RuntimeClient:
    def __init__(self, url: str, token: str) -> None:
        self._http = httpx.AsyncClient(
            base_url=url, headers={"Authorization": f"Bearer {token}"}, timeout=10
        )

    async def close(self) -> None:
        await self._http.aclose()

    async def _request(self, method: str, path: str, **kwargs: Any) -> httpx.Response:
        try:
            response = await self._http.request(method, path, **kwargs)
        except httpx.HTTPError as exc:
            raise RuntimeUnavailable(type(exc).__name__) from exc
        if response.status_code >= 500 or response.status_code == 429:
            raise RuntimeUnavailable(f"HTTP {response.status_code}")
        if response.status_code >= 400 and response.status_code != 404:
            raise RuntimeRejected(f"HTTP {response.status_code}")
        return response

    async def create_box(self, request: dict[str, Any]) -> None:
        """Idempotent on run_id."""
        platform_contracts.validate("box-request", request)
        response = await self._request("POST", "/v1/boxes", json=request)
        if response.status_code == 404:
            raise RuntimeRejected("HTTP 404")

    async def get_box(self, run_id: str) -> dict[str, Any] | None:
        response = await self._request("GET", f"/v1/boxes/{run_id}")
        if response.status_code == 404:
            return None
        box: dict[str, Any] = response.json()
        return box

    async def delete_box(self, run_id: str) -> None:
        await self._request("DELETE", f"/v1/boxes/{run_id}")

    async def try_delete_box(self, run_id: str) -> None:
        """For request handlers. The worker of the run deletes again if this fails."""
        try:
            await self.delete_box(run_id)
        except (RuntimeUnavailable, RuntimeRejected) as exc:
            log.warning("box of %s not closed yet: %s", run_id, exc)
