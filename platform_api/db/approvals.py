"""Approvals. Every change locks the run row first, so decisions, uses, expiry, cancel and freeze
of one run happen one after the other."""

import json
import uuid
from datetime import timedelta
from typing import Any

import procrastinate
from cryptography.fernet import Fernet
from platform_contracts import args_digest
from platform_contracts.models.approval import Approval as ApprovalOut
from sqlalchemy import exists, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from platform_api.catalog import ToolCatalog
from platform_api.config import Settings
from platform_api.db.models import Approval, Run
from platform_api.db.runs import append_event, get_run, now, transition
from platform_api.dispatch import make_ready
from platform_api.errors import ApiError


def approval_out(row: Approval, fernet: Fernet) -> ApprovalOut:
    values = {name: getattr(row, name) for name in ApprovalOut.model_fields}
    values["summary"] = fernet.decrypt(row.summary).decode()
    return ApprovalOut.model_validate(values)


def digest_of(tool: str, arguments: dict[str, Any]) -> str:
    try:
        return args_digest(tool, arguments)
    except ValueError as exc:  # e.g. an integer JSON cannot carry exactly
        raise ApiError(422, "invalid_arguments", "arguments cannot be digested") from exc


async def approvals_of_attempt(session: AsyncSession, run_id: str, attempt: int) -> list[Approval]:
    query = (
        select(Approval)
        .where(Approval.run_id == run_id, Approval.attempt == attempt)
        .order_by(Approval.created_at)
    )
    return list(await session.scalars(query))


async def open_approval(
    session: AsyncSession,
    run: Run,
    *,
    tool: str,
    arguments: dict[str, Any],
    tool_call_id: str,
    catalog: ToolCatalog,
    fernet: Fernet,
    ttl_seconds: int,
) -> Approval:
    summary = catalog.summary(tool, arguments)
    created = now()
    row = Approval(
        approval_id=f"apr_{uuid.uuid4().hex}",
        run_id=run.run_id,
        attempt=run.attempt,
        tenant=run.tenant,
        agent=run.agent,
        tool=tool,
        tool_call_id=tool_call_id,
        args_digest=digest_of(tool, arguments),
        arguments=fernet.encrypt(json.dumps(arguments).encode()),
        summary=fernet.encrypt(summary.encode()),
        tainted=run.tainted,
        status="pending",
        requested_by=run.subject_hash,
        expires_at=created + timedelta(seconds=ttl_seconds),
        created_at=created,
    )
    session.add(row)
    await append_event(
        session, run.run_id, "approval_required", {"approval_id": row.approval_id, "tool": tool}
    )
    return row


async def _expire_run(session: AsyncSession, run: Run) -> bool:
    """End a waiting run whose pending approval ran out of time."""
    overdue = await session.scalar(
        select(
            exists().where(
                Approval.run_id == run.run_id,
                Approval.status == "pending",
                Approval.expires_at <= now(),
            )
        )
    )
    if not overdue or run.status != "waiting_approval":
        return False
    await transition(
        session,
        run.tenant,
        run.run_id,
        "rejected",
        error={"code": "approval_expired", "message": "nobody decided in time"},
    )
    return True


async def expire_overdue(sessions: async_sessionmaker[AsyncSession]) -> list[str]:
    """Reject the runs whose approvals expired; return their ids."""
    query = (
        select(Approval.tenant, Approval.run_id)
        .where(Approval.status == "pending", Approval.expires_at <= now())
        .distinct()
    )
    async with sessions() as session:
        overdue = (await session.execute(query)).all()
    expired = []
    for tenant, run_id in overdue:
        async with sessions.begin() as session:
            run = await get_run(session, tenant, run_id, for_update=True)
            if run is not None and await _expire_run(session, run):
                expired.append(run_id)
    return expired


async def decide(
    sessions: async_sessionmaker[AsyncSession],
    queue: procrastinate.App,
    tenant: str,
    approval_id: str,
    *,
    approve: bool,
    decided_by: str,
    decider_pseudonym: str,
    reason: str | None,
    settings: Settings,
) -> Approval:
    """The one way a decision enters, whatever its source. Queues the run after the last one."""
    too_late = ApiError(409, "approval_expired", "the approval is no longer open")
    async with sessions.begin() as session:
        row = await session.get(Approval, approval_id)
        if row is None or row.tenant != tenant:
            raise ApiError(404, "approval_not_found", "approval not found")
        run = await get_run(session, tenant, row.run_id, for_update=True)
        assert run is not None
        await session.refresh(row)  # it may have changed while we waited for the lock
        if row.status in ("approved", "denied", "used"):
            raise ApiError(409, "already_decided", "the approval was already decided")
        if row.status == "expired":
            raise too_late
        if settings.separate_approver and decider_pseudonym == row.requested_by:
            raise ApiError(403, "self_approval", "the person who started the run cannot decide")
        if not await _expire_run(session, run):
            row.status = "approved" if approve else "denied"
            row.decided_by = decided_by
            row.reason = reason
            await session.flush()
            open_left = await session.scalar(
                select(exists().where(Approval.run_id == run.run_id, Approval.status == "pending"))
            )
            if not open_left:
                await make_ready(session, queue, settings, run)
            return row
    raise too_late  # outside the block, so that the rejection is committed


async def use_approval(
    sessions: async_sessionmaker[AsyncSession], run_id: str, tool: str, digest: str
) -> str:
    """Spend one approval for exactly this call. Of two calls at the same time one loses."""
    async with sessions.begin() as session:
        run = (
            await session.scalars(select(Run).where(Run.run_id == run_id).with_for_update())
        ).one_or_none()
        if run is None:
            raise ApiError(404, "run_not_found", f"run {run_id} not found")
        row = None
        if run.status == "running":
            row = (
                await session.scalars(
                    select(Approval)
                    .where(
                        Approval.run_id == run_id,
                        Approval.tool == tool,
                        Approval.args_digest == digest,
                        Approval.status == "approved",
                        Approval.expires_at > now(),
                    )
                    .order_by(Approval.created_at)
                    .limit(1)
                )
            ).one_or_none()
        if row is None:
            raise ApiError(409, "no_approval", "no approval covers this call", run_id=run_id)
        row.status = "used"
        row.used_at = now()
        return row.approval_id
