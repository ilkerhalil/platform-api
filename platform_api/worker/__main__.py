"""`python -m platform_api.worker`"""

import asyncio
import logging

import procrastinate
from cryptography.fernet import Fernet
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from platform_api.bridges.docket import DocketClient
from platform_api.bridges.langfuse import LangfuseClient
from platform_api.bridges.runtime import RuntimeClient
from platform_api.config import Settings
from platform_api.db.approvals import expire_overdue
from platform_api.dispatch import dispatch_all
from platform_api.queue import (
    CHILD_QUEUE,
    RUN_QUEUE,
    RUN_TASK,
    SCORE_TASK,
    SIDE_QUEUE,
    WEBHOOK_TASK,
    queue_app,
)
from platform_api.tokens import Signer
from platform_api.worker.flows import advance_flows
from platform_api.worker.side import send_score
from platform_api.worker.tasks import WorkerServices, run_box
from platform_api.worker.webhooks import handle_event

log = logging.getLogger("platform_api.worker")


async def recover_stalled(app: procrastinate.App, seconds: float) -> None:
    """Give the jobs of dead workers to a living one."""
    while True:
        try:
            for job in await app.job_manager.get_stalled_jobs(seconds_since_heartbeat=seconds):
                log.warning("retrying job %s of a stalled worker", job.id)
                await app.job_manager.retry_job(job)
        except Exception:  # the loop must survive a database outage
            log.exception("stalled job check failed")
        await asyncio.sleep(seconds / 3)


async def sweep(services: WorkerServices) -> None:
    """Reject what nobody decided in time, and fill slots that became free."""
    while True:
        try:
            for run_id in await expire_overdue(services.sessions):
                log.info("run %s rejected: approval expired", run_id)
                await services.runtime.try_delete_box(run_id)
            await dispatch_all(services.sessions, services.queue, services.settings)
        except Exception:  # the loop must survive a database outage
            log.exception("sweep failed")
        await asyncio.sleep(services.settings.sweep_seconds)


async def main() -> None:
    settings = Settings()
    signer = Signer(settings.run_token_key_file, settings.run_token_previous_key_files)
    app = queue_app(settings.conninfo)
    engine = create_async_engine(
        settings.database_url,
        pool_size=10,
        max_overflow=2 * settings.worker_concurrency,
        hide_parameters=True,
    )
    services = WorkerServices(
        settings=settings,
        sessions=async_sessionmaker(engine, expire_on_commit=False),
        signer=signer,
        runtime=RuntimeClient(settings.runtime_url, settings.runtime_token.get_secret_value()),
        queue=app,
        docket=DocketClient(settings.docket_url, settings.docket_audience, signer),
        fernet=Fernet(settings.data_key.get_secret_value()),
    )

    @app.task(name=RUN_TASK, retry=procrastinate.RetryStrategy(wait=2))
    async def _run_box(tenant: str, run_id: str) -> None:
        await run_box(services, tenant, run_id)

    langfuse = LangfuseClient(settings)

    @app.task(
        name=SCORE_TASK,
        queue=SIDE_QUEUE,
        retry=procrastinate.RetryStrategy(max_attempts=8, exponential_wait=3),
    )
    async def _send_score(feedback_id: str) -> None:
        await send_score(services.sessions, langfuse, feedback_id)

    @app.task(
        name=WEBHOOK_TASK,
        queue=SIDE_QUEUE,
        retry=procrastinate.RetryStrategy(max_attempts=10, exponential_wait=2),
    )
    async def _handle_event(event_id: str) -> None:
        await handle_event(services, services.fernet, event_id)

    async with app.open_async():
        background = [
            asyncio.create_task(recover_stalled(app, settings.stalled_worker_seconds)),
            asyncio.create_task(sweep(services)),
            asyncio.create_task(advance_flows(services)),
            *(
                asyncio.create_task(
                    app.run_worker_async(
                        queues=[name],
                        concurrency=concurrency,
                        update_heartbeat_interval=settings.stalled_worker_seconds / 3,
                        stalled_worker_timeout=settings.stalled_worker_seconds,
                        fetch_job_polling_interval=settings.poll_seconds,
                        install_signal_handlers=False,
                    )
                )
                # Called agents have their own slots: their parents occupy the others.
                for name, concurrency in (
                    (SIDE_QUEUE, 10),
                    (CHILD_QUEUE, settings.worker_concurrency),
                )
            ),
        ]
        try:
            await app.run_worker_async(
                queues=[RUN_QUEUE],
                concurrency=settings.worker_concurrency,
                update_heartbeat_interval=settings.stalled_worker_seconds / 3,
                stalled_worker_timeout=settings.stalled_worker_seconds,
                fetch_job_polling_interval=settings.poll_seconds,
                # Jobs still watching a box are aborted at shutdown and retried elsewhere.
                shutdown_graceful_timeout=5,
            )
        finally:
            for task in background:
                task.cancel()
            await services.runtime.close()
            await langfuse.close()
            await services.docket.close()
            await engine.dispose()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    asyncio.run(main())
