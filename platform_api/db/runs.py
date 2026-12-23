"""Run state. Every status change goes through `transition`, every event through `append_event`."""

from datetime import UTC, datetime
from typing import Any

from platform_contracts import TERMINAL, check_transition
from sqlalchemy import delete, func, select, text, update
from sqlalchemy.ext.asyncio import AsyncSession

from platform_api.db.models import Approval, Checkpoint, CheckpointWrite, Run, RunEvent

CHANNEL = "run_events"


def now() -> datetime:
    return datetime.now(UTC)


async def get_run(
    session: AsyncSession, tenant: str, run_id: str, *, for_update: bool = False
) -> Run | None:
    query = select(Run).where(Run.tenant == tenant, Run.run_id == run_id)
    if for_update:
        query = query.with_for_update().execution_options(populate_existing=True)
    return (await session.scalars(query)).one_or_none()


async def append_event(
    session: AsyncSession,
    run_id: str,
    type_: str,
    data: dict[str, Any],
    ts: datetime | None = None,
) -> int:
    # Updating the counter locks the run row until commit, so numbers have no gaps and no
    # duplicates, and a reader never sees a higher number before a lower one.
    seq: int | None = await session.scalar(
        update(Run)
        .where(Run.run_id == run_id)
        .values(last_seq=Run.last_seq + 1)
        .returning(Run.last_seq)
    )
    assert seq is not None
    session.add(RunEvent(run_id=run_id, seq=seq, type=type_, ts=ts or now(), data=data))
    await session.flush()
    await session.execute(select(func.pg_notify(CHANNEL, run_id)))
    return seq


async def transition(
    session: AsyncSession, tenant: str, run_id: str, target: str, **fields: Any
) -> Run:
    """Lock the run, check the change against the contract and apply it.

    Raises IllegalTransition. The row lock makes two concurrent changes run one after the other,
    so the second one is checked against the result of the first.
    """
    run = await get_run(session, tenant, run_id, for_update=True)
    if run is None:
        raise LookupError(run_id)
    check_transition(run.status, target)
    if run.status == "running" and run.attempt_started_at is not None:
        run.seconds_used += (now() - run.attempt_started_at).total_seconds()
    run.status = target
    if target != "running":
        run.slot = False  # a paused or finished run occupies nothing
    if target == "running":
        run.started_at = run.started_at or now()
        run.attempt_started_at = run.heartbeat_at = now()
    if target in TERMINAL:
        run.finished_at = now()
        run.ready_at = None
        await _discard_pause_state(session, run_id)
        await _end_children(session, tenant, run_id, target)
    for name, value in fields.items():
        setattr(run, name, value)
    await session.flush()
    await append_event(session, run_id, "status", {"status": target})
    return run


async def _end_children(session: AsyncSession, tenant: str, run_id: str, ended: str) -> None:
    """Agents called by a finished run have nobody to answer."""
    children = await session.scalars(
        select(Run.run_id)
        .where(
            Run.tenant == tenant,
            Run.parent_run_id == run_id,
            Run.trigger == "agent",
            Run.status.not_in(TERMINAL),
        )
        .with_for_update()
    )
    for child in children.all():
        await transition(session, tenant, child, "frozen" if ended == "frozen" else "cancelled")


async def _discard_pause_state(session: AsyncSession, run_id: str) -> None:
    """A finished run keeps no agent state and waits for no decision."""
    await session.execute(delete(Checkpoint).where(Checkpoint.run_id == run_id))
    await session.execute(delete(CheckpointWrite).where(CheckpointWrite.run_id == run_id))
    await session.execute(
        update(Approval)
        .where(Approval.run_id == run_id, Approval.status == "pending")
        .values(status="expired")
    )


async def _advisory_lock(session: AsyncSession, key: str, *, shared: bool = False) -> None:
    """Released at commit."""
    function = "pg_advisory_xact_lock_shared" if shared else "pg_advisory_xact_lock"
    await session.execute(text(f"SELECT {function}(hashtextextended(:key, 0))"), {"key": key})


async def lock_agent(session: AsyncSession, tenant: str, agent: str, *, shared: bool) -> None:
    """Orders accepting a run against freezing its agent."""
    await _advisory_lock(session, f"agent:{tenant}/{agent}", shared=shared)


async def lock_team(session: AsyncSession, tenant: str, team: str) -> None:
    """Orders counting a team's runs against adding to them."""
    await _advisory_lock(session, f"team:{tenant}/{team}")
