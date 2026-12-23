"""Endpoints the box calls with its run token, and the gateway's run state check."""

from typing import Annotated, Any, Literal

from fastapi import APIRouter
from pydantic import AwareDatetime, BaseModel, ConfigDict, Field
from sqlalchemy import select, update

from platform_api.api.deps import BoxDep, PrincipalDep, ServicesDep, live_run
from platform_api.api.runs import not_found
from platform_api.db.approvals import approvals_of_attempt
from platform_api.db.models import Run
from platform_api.db.runs import append_event, now, transition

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


class DecisionOut(BaseModel):
    approval_id: str
    tool_call_id: str
    tool: str
    args_digest: str
    status: Literal["approved", "denied"]
    reason: str | None


class Resume(BaseModel):
    decisions: list[DecisionOut]


class InputOut(BaseModel):
    input: dict[str, Any]
    resume: Resume | None


class ResultIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    status: Literal["completed", "handed_off", "cancelled", "frozen", "failed"]
    result: Any = None
    error: dict[str, Any] | None = None
    cost_usd: float = Field(default=0, ge=0)


class ActiveOut(BaseModel):
    active: bool
    tainted: bool


@router.post("/v1/runs/{run_id}/events")
async def post_events(
    run_id: str, body: EventsIn, claims: BoxDep, services: ServicesDep
) -> EventsOut:
    async with services.sessions.begin() as session:
        run = await live_run(session, claims, for_update=True)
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
        run = await live_run(session, claims)
        if run.attempt == 1:
            return InputOut(input=run.input, resume=None)
        rows = await approvals_of_attempt(session, run_id, run.attempt - 1)
    decisions = [
        DecisionOut(
            approval_id=row.approval_id,
            tool_call_id=row.tool_call_id,
            tool=row.tool,
            args_digest=row.args_digest,
            # A spent approval was an approval.
            status="denied" if row.status == "denied" else "approved",
            reason=row.reason,
        )
        for row in rows
    ]
    return InputOut(input=run.input, resume=Resume(decisions=decisions))


@router.post("/v1/runs/{run_id}/result", status_code=204)
async def post_result(run_id: str, body: ResultIn, claims: BoxDep, services: ServicesDep) -> None:
    async with services.sessions.begin() as session:
        run = await live_run(session, claims, for_update=True)
        await append_event(session, run_id, "result", {"status": body.status})
        await transition(
            session,
            claims["tenant"],
            run_id,
            body.status,
            result=body.result,
            error=body.error,
            cost_usd=run.cost_usd + body.cost_usd,
        )


@router.get("/v1/runs/{run_id}/active")
async def active(run_id: str, person: PrincipalDep, services: ServicesDep) -> ActiveOut:
    """For policy-service, which serves every tenant; the answer is a single boolean."""
    person.require("service")
    async with services.sessions() as session:
        query = select(Run.status, Run.tainted).where(Run.run_id == run_id)
        row = (await session.execute(query)).one_or_none()
    if row is None:
        raise not_found(run_id)
    return ActiveOut(active=row.status == "running", tainted=row.tainted)


@router.post("/v1/runs/{run_id}:taint", status_code=204)
async def taint(run_id: str, person: PrincipalDep, services: ServicesDep) -> None:
    """The run is about to read external text. Never cleared."""
    person.require("service")
    async with services.sessions.begin() as session:
        marked = await session.scalar(
            update(Run).where(Run.run_id == run_id).values(tainted=True).returning(Run.run_id)
        )
    if marked is None:
        raise not_found(run_id)
