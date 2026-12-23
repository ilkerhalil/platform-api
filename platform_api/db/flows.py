"""Flow state. A flow changes only under the lock of its flow_run row. Its step runs are found by
the idempotency scope they were accepted with, whether flow_step records them yet or not."""

from datetime import datetime
from typing import Any

from platform_contracts import TERMINAL
from sqlalchemy import ForeignKey, Index, func, select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import Mapped, mapped_column

from platform_api.db.models import Base, IdempotencyKey, Run
from platform_api.db.runs import get_run, now, transition

ACTIVE = ("running", "waiting_person")
OPEN_STEP = ("running", "waiting_person")


class FlowRun(Base):
    __tablename__ = "flow_run"
    __table_args__ = (
        Index("flow_run_tenant_created", "tenant", "created_at"),
        Index("flow_run_status", "status"),
    )

    flow_run_id: Mapped[str] = mapped_column(primary_key=True)
    tenant: Mapped[str]
    flow: Mapped[str]
    definition: Mapped[dict[str, Any]]  # as it was when the flow started
    env: Mapped[str]
    status: Mapped[str] = mapped_column(default="running")
    # Who started it: every step runs for this subject, asked as this caller.
    subject_type: Mapped[str]
    subject_id: Mapped[str]
    subject_hash: Mapped[str]
    caller_name: Mapped[str]
    pilot_group: Mapped[str | None]
    input: Mapped[dict[str, Any]]
    rounds: Mapped[dict[str, Any]]  # step -> how often a loop made it start over
    loops: Mapped[dict[str, Any]]  # step -> how often its loop went back
    pending: Mapped[bool] = mapped_column(default=True)  # the worker has something to do
    deadline: Mapped[datetime | None]  # the next time limit
    error: Mapped[dict[str, Any] | None]
    created_at: Mapped[datetime] = mapped_column(server_default=func.now())
    finished_at: Mapped[datetime | None]


class FlowStep(Base):
    __tablename__ = "flow_step"

    flow_run_id: Mapped[str] = mapped_column(ForeignKey("flow_run.flow_run_id"), primary_key=True)
    step_id: Mapped[str] = mapped_column(primary_key=True)
    round: Mapped[int] = mapped_column(primary_key=True)
    # running, waiting_person, completed, approved, skipped, ignored, failed, cancelled
    status: Mapped[str]
    run_id: Mapped[str | None] = mapped_column(ForeignKey("run.run_id"))
    output: Mapped[dict[str, Any] | None]
    tainted: Mapped[bool] = mapped_column(default=False)
    reason: Mapped[str | None]  # why a person is asked, or what went wrong
    decided_by: Mapped[str | None]
    comment: Mapped[str | None]
    created_at: Mapped[datetime] = mapped_column(server_default=func.now())


def scope(flow_run_id: str) -> str:
    """Idempotency scope of a flow's step runs."""
    return f"flow/{flow_run_id}"


async def lock_flow(
    session: AsyncSession, flow_run_id: str, *, skip_locked: bool = False
) -> FlowRun | None:
    query = (
        select(FlowRun)
        .where(FlowRun.flow_run_id == flow_run_id)
        .with_for_update(skip_locked=skip_locked)
        .execution_options(populate_existing=True)
    )
    return (await session.scalars(query)).one_or_none()


async def steps_of(session: AsyncSession, flow_run_id: str) -> list[FlowStep]:
    query = (
        select(FlowStep)
        .where(FlowStep.flow_run_id == flow_run_id)
        .order_by(FlowStep.created_at, FlowStep.step_id, FlowStep.round)
    )
    return list(await session.scalars(query))


async def end_flow(
    session: AsyncSession, flow: FlowRun, status: str, error: dict[str, Any] | None = None
) -> list[str]:
    """End a locked flow and every run it still has; return the runs whose boxes must go."""
    flow.status, flow.error, flow.finished_at = status, error, now()
    flow.pending, flow.deadline = False, None
    for step in await steps_of(session, flow.flow_run_id):
        if step.status in OPEN_STEP:
            step.status = "cancelled"
    query = (
        select(Run.run_id)
        .join(IdempotencyKey, IdempotencyKey.run_id == Run.run_id)
        .where(IdempotencyKey.tenant == flow.tenant)
        .where(IdempotencyKey.caller == scope(flow.flow_run_id), Run.status.not_in(TERMINAL))
    )
    boxes = []
    for run_id in (await session.scalars(query)).all():
        run = await get_run(session, flow.tenant, run_id, for_update=True)
        assert run is not None
        if run.status in TERMINAL:
            continue
        if run.status != "queued":
            boxes.append(run_id)
        await transition(session, flow.tenant, run_id, "cancelled")
    return boxes
