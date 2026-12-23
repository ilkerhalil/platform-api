"""The two calls of agent-gateway for agent-to-agent calls."""

from typing import Annotated, Any

from fastapi import APIRouter, Query, Response
from platform_contracts.models.run import Run as RunOut
from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy import select, update

from platform_api.accept import NewRun, accept_run
from platform_api.api.deps import AgentName, PrincipalDep, Services, ServicesDep
from platform_api.api.runs import SETTLED, _wait_until_settled, load_run, not_found, run_out
from platform_api.children import CHILD_TRIGGER
from platform_api.db.models import Run, Subject

router = APIRouter(tags=["agent calls"])


class CeilingIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    scopes: list[Annotated[str, Field(min_length=1, max_length=200)]] = Field(max_length=200)


class ChildIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    agent: AgentName
    input: str | dict[str, Any]
    call_key: str = Field(min_length=1, max_length=200)


@router.post("/v1/runs/{run_id}:ceiling", status_code=204)
async def ceiling(
    run_id: str, body: CeilingIn, person: PrincipalDep, services: ServicesDep
) -> None:
    """The scopes of the calling run's grant, stored before a call to another agent."""
    person.require("service")
    async with services.sessions.begin() as session:
        stored = await session.scalar(
            update(Run)
            .where(Run.run_id == run_id)
            .values(own_scopes=sorted(set(body.scopes)))
            .returning(Run.run_id)
        )
    if stored is None:
        raise not_found(run_id)


async def _parent(services: Services, run_id: str) -> tuple[Run, str]:
    async with services.sessions() as session:
        row = (
            await session.execute(
                select(Run, Subject.subject_id)
                .join(Subject, Subject.pseudonym == Run.subject_hash)
                .where(Run.run_id == run_id)
            )
        ).one_or_none()
    if row is None:
        raise not_found(run_id)
    return row[0], row[1]


@router.post(
    "/v1/runs/{run_id}/children",
    status_code=202,
    responses={200: {"model": RunOut, "description": "Finished within `wait`"}},
)
async def call_agent(
    run_id: str,
    body: ChildIn,
    response: Response,
    person: PrincipalDep,
    services: ServicesDep,
    wait: Annotated[int, Query(ge=0, le=20)] = 0,
) -> RunOut:
    person.require("service")
    parent, subject_id = await _parent(services, run_id)
    input_ = body.input if isinstance(body.input, dict) else {"input": body.input}
    child_id = await accept_run(
        services,
        NewRun(
            tenant=parent.tenant,
            agent=body.agent,
            env=parent.env,
            input=input_,
            subject_type=parent.subject_type,
            subject_id=subject_id,
            caller=f"child:{run_id}",
            caller_name=parent.caller_name,
            key=body.call_key,
            trigger=CHILD_TRIGGER,
            pilot_group=parent.pilot_group,
            priority=parent.priority,
            parent_run_id=run_id,
        ),
    )
    if wait:
        await _wait_until_settled(services, parent.tenant, child_id, wait)
    child = await load_run(services, parent.tenant, child_id)
    if wait and child.status in SETTLED:
        response.status_code = 200
    return run_out(child)
