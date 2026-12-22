"""The job queue. A job is written in the transaction that writes its run."""

from typing import Any

import procrastinate
from sqlalchemy.ext.asyncio import AsyncSession

RUN_TASK = "platform_api.run_box"


def queue_app(conninfo: str) -> procrastinate.App:
    return procrastinate.App(connector=procrastinate.PsycopgConnector(conninfo=conninfo))


def lock_key(tenant: str, input_: dict[str, Any]) -> str | None:
    """Runs that name the same repository in `input.repo` execute one at a time."""
    repo = input_.get("repo")
    return f"{tenant}/repo/{repo}" if isinstance(repo, str) and repo else None


async def enqueue_run(
    queue: procrastinate.App,
    session: AsyncSession,
    tenant: str,
    run_id: str,
    lock: str | None,
) -> None:
    connection = await (await session.connection()).get_raw_connection()
    deferrer = queue.configure_task(
        name=RUN_TASK, allow_unknown=True, lock=lock, connection=connection.driver_connection
    )
    await deferrer.defer_async(tenant=tenant, run_id=run_id)
