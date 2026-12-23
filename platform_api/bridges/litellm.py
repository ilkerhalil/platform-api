"""Team budgets and spend. A view only: anything it cannot say is left empty."""

import asyncio
import logging

import httpx

log = logging.getLogger(__name__)

# agent-gateway's sync_teams sets max_budget, the hard stop, at 120 percent of the monthly budget.
_HARD_STOP = 1.2


class LiteLlm:
    def __init__(self, url: str | None, api_key: str) -> None:
        self._http = (
            httpx.AsyncClient(
                base_url=url, headers={"Authorization": f"Bearer {api_key}"}, timeout=5
            )
            if url
            else None
        )

    async def close(self) -> None:
        if self._http:
            await self._http.aclose()

    async def _team(self, team: str) -> tuple[float | None, float | None]:
        assert self._http
        try:
            response = await self._http.get("/team/info", params={"team_id": team})
            response.raise_for_status()
            info = response.json()["team_info"]
            budget = info.get("max_budget")
            spend = info.get("spend")
        except (httpx.HTTPError, ValueError, KeyError, TypeError, AttributeError) as exc:
            log.warning("no budget for team %s: %s", team, type(exc).__name__)
            return None, None
        return (None if budget is None else round(budget / _HARD_STOP, 6)), spend

    async def teams(self, names: set[str]) -> dict[str, tuple[float | None, float | None]]:
        if not self._http:
            return {}
        found = await asyncio.gather(*map(self._team, names))
        return dict(zip(names, found, strict=True))
