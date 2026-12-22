"""docket, always with a signed identity: the platform for resolve, the person for the rest."""

from typing import Any

import httpx

from platform_api.auth import Principal
from platform_api.errors import ApiError
from platform_api.tokens import Signer

# Platform role -> docket role. Other roles cannot change anything in docket.
ROLE_MAP = {"developer": "publisher", "security": "security"}


def docket_error(response: httpx.Response) -> ApiError:
    """docket's status and code, unchanged, in the platform error body."""
    try:
        body = response.json()
        code, message = str(body["error"]), str(body.get("message") or body["error"])
        detail = body.get("detail")
    except (ValueError, KeyError, TypeError):
        code, message, detail = "docket_error", "docket refused the request", None
    details = detail if isinstance(detail, dict) else None
    return ApiError(response.status_code, code, message, details=details)


class DocketClient:
    def __init__(self, url: str, audience: str, signer: Signer) -> None:
        self._http = httpx.AsyncClient(base_url=url, timeout=5)
        self._audience = audience
        self._signer = signer

    async def close(self) -> None:
        await self._http.aclose()

    async def _request(
        self, method: str, path: str, actor: str, roles: list[str], tenant: str, **kwargs: Any
    ) -> httpx.Response:
        token = self._signer.docket_assertion(self._audience, actor, roles, tenant)
        try:
            return await self._http.request(
                method, path, headers={"Authorization": f"Bearer {token}"}, **kwargs
            )
        except httpx.HTTPError as exc:
            raise ApiError(503, "docket_unavailable", "docket cannot be reached") from exc

    async def resolve(
        self, tenant: str, agent: str, env: str, subject_type: str, subject: str
    ) -> dict[str, Any]:
        response = await self._request(
            "GET",
            f"/v1/agents/{tenant}/{agent}/resolve",
            "platform-api",
            ["runtime"],
            tenant,
            params={"env": env, "subject_type": subject_type, "subject": subject},
        )
        # 401 and 403 mean docket does not trust the platform, not that the caller may not.
        if response.status_code in (401, 403) or response.status_code >= 500:
            raise ApiError(503, "docket_unavailable", "docket cannot answer")
        if response.status_code != 200:
            raise docket_error(response)
        resolved: dict[str, Any] = response.json()
        return resolved

    async def as_person(
        self,
        person: Principal,
        method: str,
        path: str,
        *,
        write: bool = False,
        **kwargs: Any,
    ) -> httpx.Response:
        if write:
            roles = sorted({ROLE_MAP[r] for r in person.roles if r in ROLE_MAP})
        else:
            roles = ["publisher"]  # docket has no read-only role
        return await self._request(method, path, person.sub, roles, person.tenant, **kwargs)
