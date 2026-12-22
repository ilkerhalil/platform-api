"""Invoke an agent, read runs, cancel."""

import asyncio
import hashlib
import json
import uuid
from typing import Annotated, Any, Literal

from fastapi import APIRouter, Header, Query, Response
from platform_contracts import TERMINAL
from platform_contracts.models.run import Run as RunOut
from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from platform_api.api.deps import AgentName, PrincipalDep, Services, ServicesDep
from platform_api.auth import Principal
from platform_api.db.models import IdempotencyKey, Run, Subject
from platform_api.db.runs import append_event, get_run, lock_agent, transition
from platform_api.errors import ApiError
from platform_api.queue import enqueue_run, lock_key
from platform_api.tokens import pseudonym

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


async def _replayed(
    session: AsyncSession, person: Principal, key: str, request_hash: str
) -> str | None:
    existing = await session.get(IdempotencyKey, (person.tenant, person.caller, key))
    if existing is None:
        return None
    if existing.request_hash != request_hash:
        raise ApiError(
            409,
            "idempotency_conflict",
            "this Idempotency-Key was used with different content",
            run_id=existing.run_id,
        )
    return existing.run_id


async def _accept(
    services: Services, person: Principal, agent: str, body: InvokeIn, key: str, request_hash: str
) -> str:
    """Write the run, its key and its job in one transaction; return the run_id."""
    tenant = person.tenant
    subject_type = "system" if person.is_service else "employee"
    subject = pseudonym(
        services.settings.pseudonym_key.get_secret_value(), tenant, subject_type, person.sub
    )
    async with services.sessions.begin() as session:
        await lock_agent(session, tenant, agent, shared=True)
        resolved = await services.docket.resolve(tenant, agent, body.env, subject_type, subject)
        manifest = resolved["manifest"]
        allowed = manifest.get("allowed_callers")
        if allowed and (person.client_id or person.sub) not in allowed:
            raise ApiError(403, "caller_not_allowed", "caller is not in allowed_callers")
        pilots = manifest.get("pilot_groups")
        if body.env == "pilot" and pilots and body.pilot_group not in pilots:
            raise ApiError(403, "not_in_pilot", "the agent is limited to its pilot groups")
        digest = manifest.get("package_digest") or manifest.get("content_digest")
        if not digest:
            raise ApiError(
                409, "package_digest_missing", "the active version has no package_digest"
            )

        run_id = f"run_{uuid.uuid4().hex}"
        claimed = await session.scalar(
            insert(IdempotencyKey)
            .values(
                tenant=tenant,
                caller=person.caller,
                key=key,
                request_hash=request_hash,
                run_id=run_id,
            )
            .on_conflict_do_nothing()
            .returning(IdempotencyKey.run_id)
        )
        if claimed is None:  # an identical request committed while we were resolving
            winner = await _replayed(session, person, key, request_hash)
            assert winner is not None
            return winner
        await session.execute(
            insert(Subject)
            .values(
                pseudonym=subject, tenant=tenant, subject_type=subject_type, subject_id=person.sub
            )
            .on_conflict_do_nothing()
        )
        session.add(
            Run(
                run_id=run_id,
                tenant=tenant,
                agent=agent,
                version=resolved["version"],
                package_digest=digest,
                env=body.env,
                status="queued",
                subject_type=subject_type,
                subject_hash=subject,
                trigger="api",
                chain=[agent],
                trace_id=uuid.uuid4().hex,
                pilot_group=body.pilot_group,
                input=body.input,
                max_seconds=services.settings.max_seconds,
                max_steps=services.settings.max_steps,
                budget_usd=manifest["model_policy"]["budget_usd_per_task"],
            )
        )
        await session.flush()
        await append_event(session, run_id, "status", {"status": "queued"})
        await enqueue_run(services.queue, session, tenant, run_id, lock_key(tenant, body.input))
    return run_id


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
    content = {"agent": agent, **body.model_dump()}
    request_hash = hashlib.sha256(json.dumps(content, sort_keys=True).encode()).hexdigest()
    async with services.sessions() as session:
        run_id = await _replayed(session, person, idempotency_key, request_hash)
    if run_id is None:
        run_id = await _accept(services, person, agent, body, idempotency_key, request_hash)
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
    limit: Annotated[int, Query(ge=1, le=200)] = 50,
) -> list[RunOut]:
    query = select(Run).where(Run.tenant == person.tenant)
    if agent:
        query = query.where(Run.agent == agent)
    if status:
        query = query.where(Run.status == status)
    async with services.sessions() as session:
        runs = await session.scalars(query.order_by(Run.created_at.desc()).limit(limit))
        return [run_out(run) for run in runs]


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
