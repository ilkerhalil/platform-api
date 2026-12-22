"""`python -m platform_api.worker`"""

import asyncio
import logging

import procrastinate
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from platform_api.bridges.runtime import RuntimeClient
from platform_api.config import Settings
from platform_api.queue import RUN_TASK, queue_app
from platform_api.tokens import Signer
from platform_api.worker.tasks import WorkerServices, run_box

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


async def main() -> None:
    settings = Settings()
    engine = create_async_engine(
        settings.database_url, pool_size=10, max_overflow=settings.worker_concurrency
    )
    services = WorkerServices(
        settings=settings,
        sessions=async_sessionmaker(engine, expire_on_commit=False),
        signer=Signer(settings.run_token_key_file, settings.run_token_previous_key_files),
        runtime=RuntimeClient(settings.runtime_url, settings.runtime_token.get_secret_value()),
    )
    app = queue_app(settings.conninfo)

    @app.task(name=RUN_TASK, retry=procrastinate.RetryStrategy(wait=2))
    async def _run_box(tenant: str, run_id: str) -> None:
        await run_box(services, tenant, run_id)

    async with app.open_async():
        recovery = asyncio.create_task(recover_stalled(app, settings.stalled_worker_seconds))
        try:
            await app.run_worker_async(
                concurrency=settings.worker_concurrency,
                update_heartbeat_interval=settings.stalled_worker_seconds / 3,
                stalled_worker_timeout=settings.stalled_worker_seconds,
                fetch_job_polling_interval=settings.poll_seconds,
                # Jobs still watching a box are aborted at shutdown and retried elsewhere.
                shutdown_graceful_timeout=5,
            )
        finally:
            recovery.cancel()
            await services.runtime.close()
            await engine.dispose()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    asyncio.run(main())
