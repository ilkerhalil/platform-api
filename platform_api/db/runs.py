"""Run state. Every status change goes through `transition`, every event through `append_event`."""

from datetime import UTC, datetime
from typing import Any

from platform_contracts import TERMINAL, check_transition
from sqlalchemy import func, select, text, update
from sqlalchemy.ext.asyncio import AsyncSession

from platform_api.db.models import Run, RunEvent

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
    run.status = target
    if target == "running":
        run.started_at = run.started_at or now()
        run.heartbeat_at = now()
    if target in TERMINAL:
        run.finished_at = now()
    for name, value in fields.items():
        setattr(run, name, value)
    await session.flush()
    await append_event(session, run_id, "status", {"status": target})
    return run


async def lock_agent(session: AsyncSession, tenant: str, agent: str, *, shared: bool) -> None:
    """Orders accepting a run against freezing its agent. Released at commit."""
    function = "pg_advisory_xact_lock_shared" if shared else "pg_advisory_xact_lock"
    await session.execute(
        text(f"SELECT {function}(hashtextextended(:key, 0))"), {"key": f"agent:{tenant}/{agent}"}
    )
