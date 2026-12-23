"""One job per attempt of a run: start its box through runtime-controller and watch it until the
run ends or pauses.

The job can be repeated at any point (the worker may be killed). The run row says how far it got,
and a box that was once seen is never created again.
"""

import asyncio
import logging
import math
import secrets
import uuid
from dataclasses import dataclass
from datetime import timedelta
from typing import Any

import procrastinate
from cryptography.fernet import Fernet
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from platform_api.bridges.docket import DocketClient
from platform_api.bridges.runtime import RuntimeClient, RuntimeRejected, RuntimeUnavailable
from platform_api.config import Settings
from platform_api.db.models import Run
from platform_api.db.runs import get_run, now, transition
from platform_api.dispatch import dispatch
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
    queue: procrastinate.App
    docket: DocketClient
    fernet: Fernet


def seconds_left(run: Run) -> int:
    """For the current attempt. Time waiting for people does not count; used time rounds up."""
    return run.max_seconds - math.ceil(run.seconds_used)


def budget_left(run: Run) -> float:
    return round(run.budget_usd - run.cost_usd, 9)


def box_request(signer: Signer, run: Run) -> dict[str, Any]:
    assert run.attempt_started_at is not None
    expires = run.attempt_started_at + timedelta(seconds=seconds_left(run))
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
        # The attempt is part of the token id: a box of an earlier attempt is no longer heard.
        "jti": f"{run.attempt}.{uuid.uuid4().hex}",
    }
    if run.scope_ceiling is not None:
        claims["scope_ceiling"] = run.scope_ceiling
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
            "max_seconds": seconds_left(run),
            "max_steps": run.max_steps,
            "budget_usd": budget_left(run),
        },
        "attempt": run.attempt,
    }


async def _start(services: WorkerServices, tenant: str, run_id: str) -> Run | None:
    async with services.sessions.begin() as session:
        run = await get_run(session, tenant, run_id, for_update=True)
        if run is None:
            return None
        if run.status == "queued":
            run = await transition(session, tenant, run_id, "running")
        elif run.status == "waiting_approval" and run.slot:  # decided, and its turn
            run = await transition(
                session,
                tenant,
                run_id,
                "running",
                attempt=run.attempt + 1,
                box_created_at=None,
            )
    return run


async def _same_attempt(session: AsyncSession, run: Run) -> Run | None:
    """The locked run, if it still runs the attempt this job looks at."""
    current = await get_run(session, run.tenant, run.run_id, for_update=True)
    if current is None or current.status != "running" or current.attempt != run.attempt:
        return None
    return current


async def _fail(services: WorkerServices, run: Run, code: str, message: str) -> None:
    async with services.sessions.begin() as session:
        if await _same_attempt(session, run) is None:
            return  # it ended or paused meanwhile
        await transition(
            session, run.tenant, run.run_id, "failed", error={"code": code, "message": message}
        )
    log.warning("run %s failed: %s", run.run_id, code)


async def _alive(services: WorkerServices, run: Run) -> None:
    async with services.sessions.begin() as session:
        current = await _same_attempt(session, run)
        if current is None:
            return
        current.heartbeat_at = now()
        current.box_created_at = current.box_created_at or now()


async def _check_box(services: WorkerServices, run: Run) -> None:
    try:
        if run.box_created_at is None:
            # Never started, so asking again is safe: idempotent on run_id and attempt. Not
            # asked with GET first, which may still show the box of the attempt before.
            await services.runtime.create_box(box_request(services.signer, run))
            await _alive(services, run)
            return
        box = await services.runtime.get_box(run.run_id)
        if box is not None and box["phase"] in ("pending", "running"):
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
    attempt = run.attempt if run else 0
    while run is not None and run.status == "running" and run.attempt == attempt:
        assert run.attempt_started_at is not None
        age = (now() - run.attempt_started_at).total_seconds()
        if seconds_left(run) < 1 or age > seconds_left(run) + settings.heartbeat_timeout_seconds:
            await _fail(services, run, "time_limit", "the run exceeded max_seconds")
        elif budget_left(run) <= 0:
            await _fail(services, run, "budget_exceeded", "the run has no budget left")
        else:
            # Ask before judging: after an outage of the workers the box may be fine.
            await _check_box(services, run)
            async with services.sessions() as session:
                run = await get_run(session, tenant, run_id)
            if run is None or run.status != "running" or run.attempt != attempt:
                break
            assert run.heartbeat_at is not None
            if (now() - run.heartbeat_at).total_seconds() > settings.heartbeat_timeout_seconds:
                await _fail(services, run, "heartbeat_lost", "no sign of life from the box")
            else:
                await asyncio.sleep(settings.poll_seconds)
        async with services.sessions() as session:
            run = await get_run(session, tenant, run_id)
    if run is not None:  # the slot this run held may go to the next one
        async with services.sessions.begin() as session:
            await dispatch(session, services.queue, settings, tenant, run.team)
    if run is not None and run.status in CLOSE_BOX and run.started_at is not None:
        await services.runtime.delete_box(run_id)  # an error here retries the job
