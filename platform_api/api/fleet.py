"""One line per agent: what its runs did (from here) and what docket says about it."""

import asyncio
from datetime import datetime, timedelta
from typing import Any

from fastapi import APIRouter
from platform_contracts import TERMINAL
from pydantic import AwareDatetime, BaseModel
from sqlalchemy import distinct, func, select

from platform_api.api.agents import HUMAN_ROLES
from platform_api.api.deps import AgentName, PrincipalDep, Services, ServicesDep
from platform_api.auth import Principal
from platform_api.bridges.docket import docket_error
from platform_api.db.models import Feedback, Run
from platform_api.db.runs import now
from platform_api.errors import ApiError

router = APIRouter(tags=["agents"])

_PAGE = 500


class FleetAgent(BaseModel):
    agent: str
    owner: str | None = None
    risk: str | None = None
    published_version: str | None = None
    runs: int = 0
    completed: int = 0
    failed: int = 0
    cost_usd: float = 0
    last_run_at: datetime | None = None
    last_eval_score: float | None = None
    # The owner team's month, from LiteLLM; null when it is not configured or does not know.
    team_budget_usd: float | None = None
    team_spend_usd: float | None = None


class Fleet(BaseModel):
    since: datetime
    until: datetime
    agents: list[FleetAgent]


async def _inventory(services: Services, person: Principal) -> list[dict[str, Any]]:
    found: list[dict[str, Any]] = []
    while True:
        params = {"tenant": person.tenant, "limit": _PAGE, "offset": len(found)}
        answer = await services.docket.as_person(person, "GET", "/v1/agents", params=params)
        if answer.status_code >= 400:
            # Without the inventory agents would silently be missing from the list.
            raise docket_error(answer)
        page = answer.json().get("agents", [])
        found += page
        if len(page) < _PAGE:
            return found


async def _detail(
    services: Services, person: Principal, agent: str, slots: asyncio.Semaphore
) -> dict[str, Any]:
    async with slots:
        try:
            answer = await services.docket.as_person(
                person, "GET", f"/v1/agents/{person.tenant}/{agent}"
            )
        except ApiError:
            return {}
    active: dict[str, Any] = answer.json().get("active") or {} if answer.status_code == 200 else {}
    return active


@router.get("/v1/fleet")
async def fleet(
    person: PrincipalDep,
    services: ServicesDep,
    since: AwareDatetime | None = None,
    until: AwareDatetime | None = None,
) -> Fleet:
    person.require(*HUMAN_ROLES)
    until = until or now()
    since = since or until - timedelta(days=30)
    query = (
        select(
            Run.agent,
            func.count().label("runs"),
            func.count().filter(Run.status == "completed").label("completed"),
            func.count().filter(Run.status == "failed").label("failed"),
            func.sum(Run.cost_usd).label("cost_usd"),
            func.max(Run.created_at).label("last_run_at"),
        )
        .where(Run.tenant == person.tenant, Run.created_at >= since, Run.created_at < until)
        .group_by(Run.agent)
    )
    async with services.sessions() as session:
        rows = (await session.execute(query)).all()
    agents = {row.agent: FleetAgent.model_validate(row, from_attributes=True) for row in rows}

    inventory = await _inventory(services, person)
    for entry in inventory:
        line = agents.setdefault(entry["name"], FleetAgent(agent=entry["name"]))
        line.owner = entry.get("owner_team")
        line.published_version = entry.get("active_version")
    published = [e["name"] for e in inventory if e.get("active_version")]
    slots = asyncio.Semaphore(8)
    details = await asyncio.gather(*(_detail(services, person, a, slots) for a in published))
    for name, active in zip(published, details, strict=True):
        agents[name].risk = active.get("criticality")
        agents[name].last_eval_score = active.get("success_rate")
    budgets = await services.litellm.teams({a.owner for a in agents.values() if a.owner})
    for line in agents.values():
        line.team_budget_usd, line.team_spend_usd = budgets.get(line.owner or "", (None, None))
    return Fleet(since=since, until=until, agents=[agents[name] for name in sorted(agents)])


class VersionLine(BaseModel):
    version: str
    runs: int = 0
    completed: int = 0
    failed: int = 0
    success_rate: float | None = None  # completed / finished runs
    cost_usd: float = 0
    p50_seconds: float | None = None  # time the box ran, waiting for people not counted
    p95_seconds: float | None = None
    wrong_feedback_ratio: float | None = None  # of the runs a person judged
    last_eval_score: float | None = None


class Versions(BaseModel):
    since: datetime
    until: datetime
    agent: str
    versions: list[VersionLine]


@router.get("/v1/fleet/{agent}/versions")
async def fleet_versions(
    agent: AgentName,
    person: PrincipalDep,
    services: ServicesDep,
    since: AwareDatetime | None = None,
    until: AwareDatetime | None = None,
) -> Versions:
    person.require(*HUMAN_ROLES)
    until = until or now()
    since = since or until - timedelta(days=30)
    answer = await services.docket.as_person(
        person, "GET", f"/v1/agents/{person.tenant}/{agent}/versions"
    )
    if answer.status_code >= 400:
        raise docket_error(answer)
    mine = (
        Run.tenant == person.tenant,
        Run.agent == agent,
        Run.created_at >= since,
        Run.created_at < until,
    )
    finished = Run.status.in_(TERMINAL)
    ran = finished & Run.started_at.is_not(None)

    def percentile(fraction: float) -> Any:
        return func.percentile_cont(fraction).within_group(Run.seconds_used).filter(ran)

    runs = select(
        Run.version,
        func.count().label("runs"),
        func.count().filter(Run.status == "completed").label("completed"),
        func.count().filter(Run.status == "failed").label("failed"),
        func.count().filter(finished).label("finished"),
        func.sum(Run.cost_usd).label("cost_usd"),
        percentile(0.5).label("p50_seconds"),
        percentile(0.95).label("p95_seconds"),
    ).where(*mine)
    judged = (
        select(
            Run.version,
            func.count(distinct(Run.run_id)).label("judged"),
            func.count(distinct(Run.run_id)).filter(Feedback.label == "wrong").label("wrong"),
        )
        .join(Feedback, Feedback.run_id == Run.run_id)
        .where(*mine, Feedback.source.in_(("user", "expert")))
    )
    async with services.sessions() as session:
        rows = (await session.execute(runs.group_by(Run.version))).all()
        labels = (await session.execute(judged.group_by(Run.version))).all()

    lines: dict[str, VersionLine] = {}
    for row in rows:
        line = VersionLine.model_validate(row, from_attributes=True)
        line.success_rate = row.completed / row.finished if row.finished else None
        lines[row.version] = line
    for label in labels:
        lines[label.version].wrong_feedback_ratio = label.wrong / label.judged
    for entry in answer.json().get("versions", []):
        line = lines.setdefault(entry["semver"], VersionLine(version=entry["semver"]))
        line.last_eval_score = entry.get("success_rate")
    newest_first = sorted(
        lines, key=lambda v: [int(n) if n.isdigit() else 0 for n in v.split(".")], reverse=True
    )
    return Versions(
        since=since, until=until, agent=agent, versions=[lines[v] for v in newest_first]
    )
