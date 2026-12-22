"""One job per run: start its box through runtime-controller and watch it until the run ends.

The job can be repeated at any point (the worker may be killed). The run row says how far it got,
and a box that was once seen is never created again.
"""

import asyncio
import logging
import secrets
from dataclasses import dataclass
from datetime import timedelta
from typing import Any

from platform_contracts import IllegalTransition
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from platform_api.bridges.runtime import RuntimeClient, RuntimeRejected, RuntimeUnavailable
from platform_api.config import Settings
from platform_api.db.models import Run
from platform_api.db.runs import get_run, now, transition
from platform_api.tokens import Signer

log = logging.getLogger(__name__)

# A completed box is left to the controller; these must not keep running.
CLOSE_BOX = {"cancelled", "frozen", "rejected", "failed"}


@dataclass
class WorkerServices:
    settings: Settings
    sessions: async_sessionmaker[AsyncSession]
    signer: Signer
    runtime: RuntimeClient


def box_request(signer: Signer, run: Run) -> dict[str, Any]:
    assert run.started_at is not None
    expires = run.started_at + timedelta(seconds=run.max_seconds)
    claims = {
        "sub": run.subject_hash,
        "subject_type": run.subject_type,
        "tenant": run.tenant,
        "agent": run.agent,
        "version": run.version,
        "env": run.env,
        "run_id": run.run_id,
        "chain": run.chain,
        "pilot_group": run.pilot_group,
    }
    return {
        "run_id": run.run_id,
        "tenant": run.tenant,
        "agent": run.agent,
        "version": run.version,
        "env": run.env,
        "package_ref": f"packages/{run.package_digest.removeprefix('sha256:')}.tar.gz",
        "package_digest": run.package_digest,
        "run_token": signer.run_token(claims, int(expires.timestamp())),
        "traceparent": f"00-{run.trace_id}-{secrets.token_hex(8)}-01",
        "limits": {
            "max_seconds": run.max_seconds,
            "max_steps": run.max_steps,
            "budget_usd": run.budget_usd,
        },
    }


async def _start(services: WorkerServices, tenant: str, run_id: str) -> Run | None:
    async with services.sessions.begin() as session:
        run = await get_run(session, tenant, run_id, for_update=True)
        if run is not None and run.status == "queued":
            run = await transition(session, tenant, run_id, "running")
    return run


async def _fail(services: WorkerServices, run: Run, code: str, message: str) -> None:
    try:
        async with services.sessions.begin() as session:
            await transition(
                session, run.tenant, run.run_id, "failed", error={"code": code, "message": message}
            )
    except IllegalTransition:
        return  # it ended in another way meanwhile
    log.warning("run %s failed: %s", run.run_id, code)


async def _alive(services: WorkerServices, run: Run) -> None:
    async with services.sessions.begin() as session:
        current = await get_run(session, run.tenant, run.run_id, for_update=True)
        assert current is not None
        current.heartbeat_at = now()
        current.box_created_at = current.box_created_at or now()


async def _check_box(services: WorkerServices, run: Run) -> None:
    try:
        box = await services.runtime.get_box(run.run_id)
        if box is None and run.box_created_at is None:
            # Never started, so asking again is safe (and idempotent on run_id).
            await services.runtime.create_box(box_request(services.signer, run))
            await _alive(services, run)
        elif box is not None and box["phase"] in ("pending", "running"):
            await _alive(services, run)
        elif box is not None and box["phase"] == "failed":
            await _fail(services, run, "box_failed", box.get("reason") or "the box failed")
        # succeeded or gone: the result may still arrive until the heartbeat times out
    except RuntimeRejected as exc:
        await _fail(services, run, "box_rejected", f"runtime-controller refused: {exc}")
    except RuntimeUnavailable as exc:
        log.warning("runtime-controller unavailable for %s: %s", run.run_id, exc)


async def run_box(services: WorkerServices, tenant: str, run_id: str) -> None:
    settings = services.settings
    run = await _start(services, tenant, run_id)
    while run is not None and run.status == "running":
        assert run.started_at is not None
        age = (now() - run.started_at).total_seconds()
        if age > run.max_seconds + settings.heartbeat_timeout_seconds:
            await _fail(services, run, "time_limit", "the run exceeded max_seconds")
        else:
            # Ask before judging: after an outage of the workers the box may be fine.
            await _check_box(services, run)
            async with services.sessions() as session:
                run = await get_run(session, tenant, run_id)
            if run is None or run.status != "running":
                break
            assert run.heartbeat_at is not None
            if (now() - run.heartbeat_at).total_seconds() > settings.heartbeat_timeout_seconds:
                await _fail(services, run, "heartbeat_lost", "no sign of life from the box")
            else:
                await asyncio.sleep(settings.poll_seconds)
        async with services.sessions() as session:
            run = await get_run(session, tenant, run_id)
    if run is not None and run.status in CLOSE_BOX and run.started_at is not None:
        await services.runtime.delete_box(run_id)  # an error here retries the job
