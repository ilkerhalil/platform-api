"""Server-sent events of a run, resumable with Last-Event-ID."""

import asyncio
from collections.abc import AsyncIterator
from typing import Annotated

from fastapi import APIRouter, Header
from fastapi.responses import StreamingResponse
from platform_contracts import TERMINAL
from platform_contracts.models.run_event import RunEvent as RunEventOut
from sqlalchemy import select

from platform_api.api.deps import PrincipalDep, Services, ServicesDep
from platform_api.api.runs import load_run
from platform_api.db.models import Run, RunEvent

router = APIRouter(tags=["events"])

KEEPALIVE_SECONDS = 15


async def _stream(services: Services, tenant: str, run_id: str, after: int) -> AsyncIterator[str]:
    async with services.notifier.subscribe(run_id) as changed:
        while True:
            changed.clear()
            async with services.sessions() as session:
                # Status first: a terminal status read here means all events are committed.
                status = await session.scalar(
                    select(Run.status).where(Run.tenant == tenant, Run.run_id == run_id)
                )
                events = list(
                    await session.scalars(
                        select(RunEvent)
                        .where(RunEvent.run_id == run_id, RunEvent.seq > after)
                        .order_by(RunEvent.seq)
                        .limit(500)
                    )
                )
            for event in events:
                out = RunEventOut.model_validate(
                    {name: getattr(event, name) for name in RunEventOut.model_fields}
                )
                after = event.seq
                yield f"id: {event.seq}\ndata: {out.model_dump_json()}\n\n"
            if events:
                continue
            if status in TERMINAL:
                return
            try:
                await asyncio.wait_for(changed.wait(), KEEPALIVE_SECONDS)
            except TimeoutError:
                yield ": keepalive\n\n"


@router.get(
    "/v1/runs/{run_id}/events",
    response_class=StreamingResponse,
    responses={200: {"content": {"text/event-stream": {}}, "model": RunEventOut}},
)
async def events(
    run_id: str,
    person: PrincipalDep,
    services: ServicesDep,
    last_event_id: Annotated[int, Header(ge=0)] = 0,
) -> StreamingResponse:
    await load_run(services, person.tenant, run_id)
    return StreamingResponse(
        _stream(services, person.tenant, run_id, last_event_id),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )
