"""The job queue. A job is written in the transaction that writes its run."""

from typing import Any

import procrastinate
from sqlalchemy.ext.asyncio import AsyncSession

RUN_TASK = "platform_api.run_box"
SCORE_TASK = "platform_api.send_score"
WEBHOOK_TASK = "platform_api.handle_event"

# Run jobs watch a box for minutes, so everything short has its own queue and worker slots.
RUN_QUEUE = "runs"
CHILD_QUEUE = "children"  # runs a parent is waiting for
SIDE_QUEUE = "side"


def queue_app(conninfo: str) -> procrastinate.App:
    return procrastinate.App(connector=procrastinate.PsycopgConnector(conninfo=conninfo))


def lock_key(tenant: str, input_: dict[str, Any]) -> str | None:
    """Runs that name the same repository in `input.repo` execute one at a time."""
    repo = input_.get("repo")
    return f"{tenant}/repo/{repo}" if isinstance(repo, str) and repo else None


async def _defer(
    queue: procrastinate.App,
    session: AsyncSession,
    task: str,
    queue_name: str,
    lock: str | None,
    priority: int,
    **kwargs: str,
) -> None:
    connection = await (await session.connection()).get_raw_connection()
    deferrer = queue.configure_task(
        name=task,
        queue=queue_name,
        allow_unknown=True,
        lock=lock,
        priority=priority,
        connection=connection.driver_connection,
    )
    await deferrer.defer_async(**kwargs)


async def enqueue_run(
    queue: procrastinate.App,
    session: AsyncSession,
    tenant: str,
    run_id: str,
    lock: str | None,
    priority: int,
    queue_name: str = RUN_QUEUE,
) -> None:
    await _defer(queue, session, RUN_TASK, queue_name, lock, priority, tenant=tenant, run_id=run_id)


async def enqueue_side(
    queue: procrastinate.App, session: AsyncSession, task: str, **kwargs: str
) -> None:
    await _defer(queue, session, task, SIDE_QUEUE, None, 0, **kwargs)
