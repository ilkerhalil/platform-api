"""docket bridge: reads, freeze and unfreeze, as the person who asked."""

from typing import Annotated, Any

from fastapi import APIRouter, Query, Response
from platform_contracts import TERMINAL
from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy import select

from platform_api.api.deps import AgentName, PrincipalDep, Services, ServicesDep
from platform_api.auth import Principal
from platform_api.bridges.docket import docket_error
from platform_api.db.models import Run
from platform_api.db.runs import lock_agent, transition
from platform_api.errors import ApiError

router = APIRouter(tags=["agents"])

HUMAN_ROLES = ("viewer", "developer", "approver", "security")
Limit = Annotated[int, Query(ge=1, le=200)]


class FreezeIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    reason: str = Field(min_length=1, max_length=500)


def _own_tenant(person: Principal, tenant: str) -> None:
    if tenant != person.tenant:
        raise ApiError(404, "agent_not_found", "agent not found")


async def _read(services: Services, person: Principal, path: str, **params: Any) -> Response:
    person.require(*HUMAN_ROLES)
    answer = await services.docket.as_person(person, "GET", path, params=params)
    if answer.status_code >= 400:
        raise docket_error(answer)
    return Response(answer.content, answer.status_code, media_type="application/json")


@router.get("/v1/agents")
async def list_agents(
    person: PrincipalDep,
    services: ServicesDep,
    limit: Limit = 100,
    offset: Annotated[int, Query(ge=0)] = 0,
) -> Response:
    return await _read(
        services, person, "/v1/agents", tenant=person.tenant, limit=limit, offset=offset
    )


@router.get("/v1/agents/{tenant}/{agent}")
async def get_agent(
    tenant: str, agent: AgentName, person: PrincipalDep, services: ServicesDep
) -> Response:
    _own_tenant(person, tenant)
    return await _read(services, person, f"/v1/agents/{tenant}/{agent}")


@router.get("/v1/agents/{tenant}/{agent}/versions")
async def versions(
    tenant: str, agent: AgentName, person: PrincipalDep, services: ServicesDep
) -> Response:
    _own_tenant(person, tenant)
    return await _read(services, person, f"/v1/agents/{tenant}/{agent}/versions")


@router.get("/v1/agents/{tenant}/{agent}/deployments")
async def deployments(
    tenant: str, agent: AgentName, person: PrincipalDep, services: ServicesDep
) -> Response:
    _own_tenant(person, tenant)
    return await _read(services, person, f"/v1/agents/{tenant}/{agent}/deployments")


@router.get("/v1/agents/{tenant}/{agent}/promotions")
async def promotions(
    tenant: str, agent: AgentName, person: PrincipalDep, services: ServicesDep
) -> Response:
    _own_tenant(person, tenant)
    return await _read(services, person, f"/v1/agents/{tenant}/{agent}/promotions")


@router.get("/v1/decisions")
async def decisions(person: PrincipalDep, services: ServicesDep, limit: Limit = 50) -> Response:
    return await _read(services, person, "/v1/decisions", tenant=person.tenant, limit=limit)


async def _stop_runs(services: Services, tenant: str, agent: str) -> None:
    async with services.sessions.begin() as session:
        await lock_agent(session, tenant, agent, shared=False)
        runs = (
            await session.scalars(
                select(Run)
                .where(Run.tenant == tenant, Run.agent == agent, Run.status.not_in(TERMINAL))
                .with_for_update()
            )
        ).all()
        with_box = [run.run_id for run in runs if run.status != "queued"]
        for run in runs:
            await transition(session, tenant, run.run_id, "frozen")
    for run_id in with_box:
        await services.runtime.try_delete_box(run_id)


async def _change(
    services: Services,
    person: Principal,
    tenant: str,
    agent: str,
    action: str,
    roles: tuple[str, ...],
    **kwargs: Any,
) -> Response:
    _own_tenant(person, tenant)
    person.require(*roles)
    path = f"/v1/agents/{tenant}/{agent}:{action}"
    answer = await services.docket.as_person(person, "POST", path, write=True, **kwargs)
    # A repeated freeze is a 409 in docket; runs left over from a failed attempt still stop.
    already = answer.status_code == 409 and docket_error(answer).code == "already_frozen"
    if action == "freeze" and (answer.status_code == 200 or already):
        await _stop_runs(services, tenant, agent)
    if answer.status_code >= 400:
        raise docket_error(answer)
    return Response(answer.content, answer.status_code, media_type="application/json")


@router.post("/v1/agents/{tenant}/{agent}:freeze")
async def freeze(
    tenant: str, agent: AgentName, body: FreezeIn, person: PrincipalDep, services: ServicesDep
) -> Response:
    return await _change(
        services,
        person,
        tenant,
        agent,
        "freeze",
        ("developer", "security"),
        json=body.model_dump(),
    )


@router.post("/v1/agents/{tenant}/{agent}:request-unfreeze")
async def request_unfreeze(
    tenant: str,
    agent: AgentName,
    person: PrincipalDep,
    services: ServicesDep,
    reason: Annotated[str | None, Query(max_length=500)] = None,
) -> Response:
    params = {"reason": reason} if reason else {}
    return await _change(
        services,
        person,
        tenant,
        agent,
        "request-unfreeze",
        ("developer", "security"),
        params=params,
    )


@router.post("/v1/agents/{tenant}/{agent}:unfreeze")
async def unfreeze(
    tenant: str,
    agent: AgentName,
    person: PrincipalDep,
    services: ServicesDep,
    request_id: Annotated[int | None, Query(ge=1)] = None,
) -> Response:
    params = {"request_id": request_id} if request_id else {}
    return await _change(services, person, tenant, agent, "unfreeze", ("security",), params=params)
