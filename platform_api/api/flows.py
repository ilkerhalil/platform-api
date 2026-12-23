"""Start a flow, read it, cancel it, and answer the question it asks a person."""

import hashlib
import json
import uuid
from datetime import datetime
from typing import Annotated, Any, Literal

import jsonschema
from fastapi import APIRouter, Header, Query
from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert

from platform_api.api.deps import AgentName, PrincipalDep, Services, ServicesDep
from platform_api.api.runs import MAY_RUN, InvokeIn
from platform_api.auth import Principal
from platform_api.db.flows import ACTIVE, FlowRun, end_flow, lock_flow, steps_of
from platform_api.db.models import IdempotencyKey, Subject
from platform_api.errors import ApiError
from platform_api.tokens import pseudonym

router = APIRouter(tags=["flows"])

Status = Literal[
    "running", "waiting_person", "completed", "failed", "rejected", "cancelled", "frozen"
]


class StepOut(BaseModel):
    step_id: str
    round: int
    status: str
    run_id: str | None
    output: dict[str, Any] | None
    reason: str | None
    question: str | None
    decided_by: str | None
    comment: str | None


class FlowOut(BaseModel):
    flow_run_id: str
    tenant: str
    flow: str
    env: str
    status: Status
    error: dict[str, Any] | None
    created_at: datetime
    finished_at: datetime | None


class FlowDetail(FlowOut):
    steps: list[StepOut]


class FlowDecideIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    decision: Literal["approve", "reject"]
    comment: str | None = Field(default=None, min_length=1, max_length=500)


def _not_found() -> ApiError:
    return ApiError(404, "flow_run_not_found", "flow run not found")


def _fields(flow: FlowRun) -> dict[str, Any]:
    return {name: getattr(flow, name) for name in FlowOut.model_fields}


async def _detail(services: Services, tenant: str, flow_run_id: str) -> FlowDetail:
    async with services.sessions() as session:
        flow = await session.get(FlowRun, flow_run_id)
        if flow is None or flow.tenant != tenant:
            raise _not_found()
        rows = await steps_of(session, flow_run_id)
    questions = {step["id"]: step.get("person") for step in flow.definition["steps"]}
    steps = []
    for row in rows:
        values = {n: getattr(row, n) for n in StepOut.model_fields if n != "question"}
        steps.append(StepOut(**values, question=questions[row.step_id]))
    return FlowDetail(**_fields(flow), steps=steps)


async def _check_callers(services: Services, flow: FlowRun) -> None:
    """Refuse the whole flow now rather than half way through; every step is checked again."""
    for agent in sorted({s["agent"] for s in flow.definition["steps"] if "agent" in s}):
        resolved = await services.docket.resolve(
            flow.tenant, agent, flow.env, flow.subject_type, flow.subject_hash
        )
        allowed = resolved["manifest"].get("allowed_callers")
        if allowed and flow.caller_name not in allowed:
            message = f"caller is not in allowed_callers of {agent}"
            raise ApiError(403, "caller_not_allowed", message)


def _check_input(schema: dict[str, Any], input_: dict[str, Any]) -> None:
    error = next(jsonschema.Draft202012Validator(schema).iter_errors(input_), None)
    if error is not None:  # where, not what: values are customer data
        raise ApiError(
            422,
            "invalid_input",
            "input does not fit the flow's schema",
            details={"path": list(error.absolute_path), "rule": str(error.validator)},
        )


@router.post("/v1/flows/{tenant}/{flow}/runs", status_code=202)
async def start_flow(
    tenant: str,
    flow: AgentName,
    body: InvokeIn,
    person: PrincipalDep,
    services: ServicesDep,
    idempotency_key: Annotated[str, Header(min_length=1, max_length=200)],
) -> FlowDetail:
    definition = services.flows.get(tenant, flow) if tenant == person.tenant else None
    if definition is None:
        raise ApiError(404, "flow_not_found", f"flow {tenant}/{flow} not found")
    person.require(*MAY_RUN)
    if body.pilot_group is not None and body.pilot_group not in person.groups:
        raise ApiError(403, "not_in_group", "caller is not a member of pilot_group")
    content = json.dumps({"flow": flow, **body.model_dump()}, sort_keys=True)
    request_hash = hashlib.sha256(content.encode()).hexdigest()
    key = (tenant, person.caller, idempotency_key)
    async with services.sessions() as session:
        earlier = await session.get(IdempotencyKey, key)
    if earlier is None:
        _check_input(definition.get("input", {}), body.input)
        subject_type = "system" if person.is_service else "employee"
        secret = services.settings.pseudonym_key.get_secret_value()
        row = FlowRun(
            flow_run_id=f"flow_{uuid.uuid4().hex}",
            tenant=tenant,
            flow=flow,
            definition=definition,
            env=body.env,
            subject_type=subject_type,
            subject_id=person.sub,
            subject_hash=pseudonym(secret, tenant, subject_type, person.sub),
            caller_name=person.client_id or person.sub,
            pilot_group=body.pilot_group,
            input=body.input,
            rounds={},
            loops={},
        )
        await _check_callers(services, row)
        async with services.sessions.begin() as session:
            claimed = await session.scalar(
                insert(IdempotencyKey)
                .values(
                    tenant=tenant,
                    caller=person.caller,
                    key=idempotency_key,
                    request_hash=request_hash,
                    run_id=row.flow_run_id,
                )
                .on_conflict_do_nothing()
                .returning(IdempotencyKey.run_id)
            )
            if claimed is not None:
                await session.execute(
                    insert(Subject)
                    .values(
                        pseudonym=row.subject_hash,
                        tenant=tenant,
                        subject_type=subject_type,
                        subject_id=person.sub,
                    )
                    .on_conflict_do_nothing()
                )
                session.add(row)
        async with services.sessions() as session:
            earlier = await session.get(IdempotencyKey, key)
    assert earlier is not None
    if earlier.request_hash != request_hash:
        message = "this Idempotency-Key was used with different content"
        raise ApiError(409, "idempotency_conflict", message)
    return await _detail(services, tenant, earlier.run_id)


@router.get("/v1/flow-runs")
async def list_flow_runs(
    person: PrincipalDep,
    services: ServicesDep,
    status: Status | None = None,
    limit: Annotated[int, Query(ge=1, le=200)] = 50,
) -> list[FlowOut]:
    query = select(FlowRun).where(FlowRun.tenant == person.tenant)
    if status:
        query = query.where(FlowRun.status == status)
    async with services.sessions() as session:
        rows = await session.scalars(query.order_by(FlowRun.created_at.desc()).limit(limit))
        return [FlowOut(**_fields(row)) for row in rows]


@router.get("/v1/flow-runs/{flow_run_id}")
async def get_flow_run(flow_run_id: str, person: PrincipalDep, services: ServicesDep) -> FlowDetail:
    return await _detail(services, person.tenant, flow_run_id)


@router.post("/v1/flow-runs/{flow_run_id}:cancel")
async def cancel_flow(flow_run_id: str, person: PrincipalDep, services: ServicesDep) -> FlowDetail:
    person.require(*MAY_RUN)
    async with services.sessions.begin() as session:
        flow = await lock_flow(session, flow_run_id)
        if flow is None or flow.tenant != person.tenant:
            raise _not_found()
        if flow.status not in ACTIVE:
            raise ApiError(409, "illegal_transition", f"the flow is already {flow.status}")
        boxes = await end_flow(session, flow, "cancelled")
    for run_id in boxes:
        await services.runtime.try_delete_box(run_id)
    return await _detail(services, person.tenant, flow_run_id)


def _may_decide(services: Services, person: Principal, flow: FlowRun) -> None:
    person.require("approver")
    if person.is_service:
        raise ApiError(403, "forbidden", "only a person decides")
    secret = services.settings.pseudonym_key.get_secret_value()
    decider = pseudonym(secret, person.tenant, "employee", person.sub)
    if services.settings.separate_approver and decider == flow.subject_hash:
        raise ApiError(403, "self_approval", "the person who started the flow cannot decide")


@router.post("/v1/flow-runs/{flow_run_id}/steps/{step_id}:decide")
async def decide_step(
    flow_run_id: str,
    step_id: str,
    body: FlowDecideIn,
    person: PrincipalDep,
    services: ServicesDep,
) -> FlowDetail:
    boxes: list[str] = []
    async with services.sessions.begin() as session:
        flow = await lock_flow(session, flow_run_id)
        if flow is None or flow.tenant != person.tenant:
            raise _not_found()
        _may_decide(services, person, flow)
        rows = await steps_of(session, flow_run_id)
        row = next((r for r in rows if r.step_id == step_id and r.status == "waiting_person"), None)
        if row is None:
            raise ApiError(409, "not_waiting", "the step does not wait for a person")
        row.decided_by, row.comment = person.sub, body.comment
        if body.decision == "approve":
            row.status = "approved"
            flow.status, flow.pending = "running", True
        else:
            row.status = "failed"
            error = {"code": "rejected_by_person", "message": "", "step": step_id}
            boxes = await end_flow(session, flow, "rejected", error)
    for run_id in boxes:
        await services.runtime.try_delete_box(run_id)
    return await _detail(services, person.tenant, flow_run_id)
