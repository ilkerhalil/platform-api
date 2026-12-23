"""Invoke an agent, read runs, cancel."""

import asyncio
from typing import Annotated, Any, Literal

from fastapi import APIRouter, Header, Query, Response
from platform_contracts import TERMINAL
from platform_contracts.models.run import Run as RunOut
from pydantic import AwareDatetime, BaseModel, ConfigDict, Field
from sqlalchemy import select, tuple_

from platform_api.accept import NewRun, accept_run
from platform_api.api.deps import AgentName, PrincipalDep, Services, ServicesDep
from platform_api.db.models import Run
from platform_api.db.runs import get_run, transition
from platform_api.dispatch import BACKGROUND, INTERACTIVE
from platform_api.errors import ApiError

router = APIRouter(tags=["runs"])

# A viewer only reads.
MAY_RUN = ("developer", "approver", "security", "service")

# Nothing more will happen without an outside decision.
SETTLED = TERMINAL | {"waiting_approval", "waiting_input"}


class InvokeIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    input: dict[str, Any]
    env: Literal["sandbox", "test", "pilot", "prod"] = "pilot"
    pilot_group: str | None = Field(default=None, min_length=1)


def run_out(run: Run) -> RunOut:
    return RunOut.model_validate({name: getattr(run, name) for name in RunOut.model_fields})


def not_found(run_id: str) -> ApiError:
    return ApiError(404, "run_not_found", f"run {run_id} not found")


async def load_run(services: Services, tenant: str, run_id: str) -> Run:
    async with services.sessions() as session:
        run = await get_run(session, tenant, run_id)
    if run is None:
        raise not_found(run_id)
    return run


async def _wait_until_settled(services: Services, tenant: str, run_id: str, seconds: float) -> None:
    async with services.notifier.subscribe(run_id) as changed:
        try:
            async with asyncio.timeout(seconds):
                while True:
                    changed.clear()
                    if (await load_run(services, tenant, run_id)).status in SETTLED:
                        return
                    await changed.wait()
        except TimeoutError:
            return


@router.post(
    "/v1/agents/{tenant}/{agent}/runs",
    status_code=202,
    responses={200: {"model": RunOut, "description": "Finished within `wait`"}},
)
async def invoke(
    tenant: str,
    agent: AgentName,
    body: InvokeIn,
    response: Response,
    person: PrincipalDep,
    services: ServicesDep,
    idempotency_key: Annotated[str, Header(min_length=1, max_length=200)],
    wait: Annotated[int, Query(ge=0, le=20)] = 0,
) -> RunOut:
    if tenant != person.tenant:
        raise ApiError(404, "agent_not_found", f"agent {tenant}/{agent} not found")
    person.require(*MAY_RUN)
    if body.pilot_group is not None and body.pilot_group not in person.groups:
        raise ApiError(403, "not_in_group", "caller is not a member of pilot_group")
    request = NewRun(
        tenant=tenant,
        agent=agent,
        env=body.env,
        input=body.input,
        subject_type="system" if person.is_service else "employee",
        subject_id=person.sub,
        caller=person.caller,
        caller_name=person.client_id or person.sub,
        key=idempotency_key,
        pilot_group=body.pilot_group,
        # A person is waiting, or a service holds the request open.
        priority=INTERACTIVE if wait or not person.is_service else BACKGROUND,
    )
    run_id = await accept_run(services, request)
    if wait:
        await _wait_until_settled(services, tenant, run_id, wait)
    run = await load_run(services, tenant, run_id)
    if wait and run.status in SETTLED:
        response.status_code = 200
    return run_out(run)


@router.get("/v1/runs")
async def list_runs(
    person: PrincipalDep,
    services: ServicesDep,
    agent: str | None = None,
    status: str | None = None,
    version: str | None = None,
    created_from: AwareDatetime | None = None,
    created_to: AwareDatetime | None = None,
    before: str | None = None,
    limit: Annotated[int, Query(ge=1, le=200)] = 50,
) -> list[RunOut]:
    """Newest first; `before` is the last run_id of the previous page."""
    query = select(Run).where(Run.tenant == person.tenant)
    if agent:
        query = query.where(Run.agent == agent)
    if status:
        query = query.where(Run.status == status)
    if version:
        query = query.where(Run.version == version)
    if created_from:
        query = query.where(Run.created_at >= created_from)
    if created_to:
        query = query.where(Run.created_at < created_to)
    if before:
        last = await load_run(services, person.tenant, before)
        query = query.where(tuple_(Run.created_at, Run.run_id) < (last.created_at, last.run_id))
    query = query.order_by(Run.created_at.desc(), Run.run_id.desc()).limit(limit)
    async with services.sessions() as session:
        return [run_out(run) for run in await session.scalars(query)]


@router.get("/v1/runs/{run_id}")
async def get(run_id: str, person: PrincipalDep, services: ServicesDep) -> RunOut:
    return run_out(await load_run(services, person.tenant, run_id))


@router.post("/v1/runs/{run_id}:cancel")
async def cancel(run_id: str, person: PrincipalDep, services: ServicesDep) -> RunOut:
    person.require(*MAY_RUN)
    async with services.sessions.begin() as session:
        current = await get_run(session, person.tenant, run_id, for_update=True)
        if current is None:
            raise not_found(run_id)
        had_box = current.status != "queued"
        run = await transition(session, person.tenant, run_id, "cancelled")
    if had_box:
        await services.runtime.try_delete_box(run_id)
    return run_out(run)
