"""Who runs next: each team has a limited number of slots, and only a run with a slot gets a job.

A run waits (`ready_at`) until its team has a free slot, so one team's batch never fills the
workers. Within a team the run a person waits for goes first, but while background work is waiting
one slot is kept for it.
"""

import procrastinate
from sqlalchemy import ColumnElement, exists, func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from sqlalchemy.orm import aliased

from platform_api.children import CHILD_TRIGGER
from platform_api.config import Settings
from platform_api.db.models import Run
from platform_api.db.runs import lock_team, now
from platform_api.queue import CHILD_QUEUE, enqueue_run, lock_key

BACKGROUND, INTERACTIVE = 0, 1


async def _start(session: AsyncSession, queue: procrastinate.App, run: Run) -> None:
    run.slot, run.ready_at = True, None
    if run.trigger == CHILD_TRIGGER:
        # Never behind its parent: no repository lock, and worker slots of its own.
        await enqueue_run(queue, session, run.tenant, run.run_id, None, run.priority, CHILD_QUEUE)
    else:
        lock = lock_key(run.tenant, run.input)
        await enqueue_run(queue, session, run.tenant, run.run_id, lock, run.priority)


async def _lend_slots(
    session: AsyncSession, queue: procrastinate.App, mine: tuple[ColumnElement[bool], ...]
) -> None:
    """A parent waits for its child while holding a slot, so one child at a time runs on it.
    Without this, a team whose slots are all held by waiting parents would never move."""
    parent, sibling = aliased(Run), aliased(Run)
    waiting = await session.scalars(
        select(Run)
        .where(
            *mine,
            Run.trigger == CHILD_TRIGGER,
            Run.ready_at.is_not(None),
            exists().where(parent.run_id == Run.parent_run_id, parent.status == "running"),
            ~exists().where(
                sibling.parent_run_id == Run.parent_run_id, sibling.slot, sibling.borrowed
            ),
        )
        .order_by(Run.ready_at)
        .with_for_update(skip_locked=True)
        .execution_options(populate_existing=True)
    )
    lent: set[str | None] = set()
    for run in waiting.all():
        if run.parent_run_id not in lent:
            lent.add(run.parent_run_id)
            run.borrowed = True
            await _start(session, queue, run)
    await session.flush()


async def dispatch(
    session: AsyncSession,
    queue: procrastinate.App,
    settings: Settings,
    tenant: str,
    team: str,
) -> None:
    """Give the team's free slots to its waiting runs, in the caller's transaction."""
    await lock_team(session, tenant, team)
    mine = (Run.tenant == tenant, Run.team == team)
    await _lend_slots(session, queue, mine)
    holding = (
        await session.execute(
            select(Run.priority, func.count())
            .where(*mine, Run.slot, ~Run.borrowed)
            .group_by(Run.priority)
        )
    ).all()
    held = {priority: count for priority, count in holding}
    free = settings.running_limit(team) - sum(held.values())
    if free <= 0:
        return
    waiting = (
        select(Run)
        .where(*mine, Run.ready_at.is_not(None), ~Run.slot)
        .with_for_update(skip_locked=True)
        .execution_options(populate_existing=True)
    )
    chosen: list[Run] = []
    if not held.get(BACKGROUND):
        reserved = waiting.where(Run.priority == BACKGROUND).order_by(Run.ready_at).limit(1)
        chosen += await session.scalars(reserved)
    if free > len(chosen):
        others = waiting.where(Run.run_id.not_in([run.run_id for run in chosen]))
        others = others.order_by(Run.priority.desc(), Run.ready_at).limit(free - len(chosen))
        chosen += await session.scalars(others)
    for run in chosen:
        await _start(session, queue, run)


async def make_ready(
    session: AsyncSession, queue: procrastinate.App, settings: Settings, run: Run
) -> None:
    """The run has something to do: a new one, or a paused one whose decisions are all in."""
    run.ready_at = now()
    await session.flush()
    await dispatch(session, queue, settings, run.tenant, run.team)


async def dispatch_all(
    sessions: async_sessionmaker[AsyncSession], queue: procrastinate.App, settings: Settings
) -> None:
    """For slots freed by a cancel, a freeze, a pause or a result."""
    async with sessions() as session:
        query = select(Run.tenant, Run.team).where(Run.ready_at.is_not(None)).distinct()
        teams = (await session.execute(query)).all()
    for tenant, team in teams:
        async with sessions.begin() as session:
            await dispatch(session, queue, settings, tenant, team)
