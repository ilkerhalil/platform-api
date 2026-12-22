"""Endpoints the box calls with its run token, and the gateway's run state check."""

from typing import Annotated, Any, Literal

from fastapi import APIRouter
from platform_contracts import TERMINAL
from pydantic import AwareDatetime, BaseModel, ConfigDict, Field
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from platform_api.api.deps import BoxDep, PrincipalDep, ServicesDep
from platform_api.api.runs import not_found
from platform_api.db.models import Run
from platform_api.db.runs import append_event, get_run, now, transition
from platform_api.errors import ApiError

router = APIRouter(tags=["box"])

Short = Annotated[str, Field(min_length=1, max_length=100)]


class EventData(BaseModel):
    """Summaries and references only: there is no field that could hold message content."""

    model_config = ConfigDict(extra="forbid")

    summary: Annotated[str, Field(max_length=200)] | None = None
    ref: Annotated[str, Field(max_length=500, pattern=r"^[a-z][a-z0-9+.-]*:\S+$")] | None = None
    name: Short | None = None
    tool: Short | None = None
    step: Annotated[int, Field(ge=0)] | None = None
    status: Short | None = None
    approval_id: Short | None = None
    duration_ms: Annotated[int, Field(ge=0)] | None = None


class EventIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    # `status` and `result` events are written by the server only.
    type: Literal["step_started", "step_finished", "message_delta", "approval_required"]
    ts: AwareDatetime
    data: EventData


class EventsIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    events: list[EventIn] = Field(min_length=1, max_length=100)


class EventsOut(BaseModel):
    last_seq: int


class InputOut(BaseModel):
    input: dict[str, Any]


class ResultIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    status: Literal["completed", "handed_off", "cancelled", "frozen", "failed"]
    result: Any = None
    error: dict[str, Any] | None = None
    cost_usd: float = Field(default=0, ge=0)


class ActiveOut(BaseModel):
    active: bool


async def _live_run(
    session: AsyncSession, claims: dict[str, Any], *, for_update: bool = False
) -> Run:
    run = await get_run(session, claims["tenant"], claims["run_id"], for_update=for_update)
    if run is None or run.status in TERMINAL:
        raise ApiError(401, "run_finished", "the token belongs to a finished run")
    return run


@router.post("/v1/runs/{run_id}/events")
async def post_events(
    run_id: str, body: EventsIn, claims: BoxDep, services: ServicesDep
) -> EventsOut:
    async with services.sessions.begin() as session:
        run = await _live_run(session, claims, for_update=True)
        run.heartbeat_at = now()
        run.box_created_at = run.box_created_at or now()
        await session.flush()
        for event in body.events:
            data = event.data.model_dump(exclude_none=True)
            seq = await append_event(session, run_id, event.type, data, event.ts)
    return EventsOut(last_seq=seq)


@router.get("/v1/runs/{run_id}/input")
async def get_input(run_id: str, claims: BoxDep, services: ServicesDep) -> InputOut:
    async with services.sessions() as session:
        return InputOut(input=(await _live_run(session, claims)).input)


@router.post("/v1/runs/{run_id}/result", status_code=204)
async def post_result(run_id: str, body: ResultIn, claims: BoxDep, services: ServicesDep) -> None:
    async with services.sessions.begin() as session:
        await _live_run(session, claims, for_update=True)
        await append_event(session, run_id, "result", {"status": body.status})
        await transition(
            session,
            claims["tenant"],
            run_id,
            body.status,
            result=body.result,
            error=body.error,
            cost_usd=body.cost_usd,
        )


@router.get("/v1/runs/{run_id}/active")
async def active(run_id: str, person: PrincipalDep, services: ServicesDep) -> ActiveOut:
    """For policy-service, which serves every tenant; the answer is a single boolean."""
    person.require("service")
    async with services.sessions() as session:
        status = await session.scalar(select(Run.status).where(Run.run_id == run_id))
    if status is None:
        raise not_found(run_id)
    return ActiveOut(active=status not in TERMINAL)
