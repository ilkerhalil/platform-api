"""Handle one stored event: route it and, when it asks for work, accept a run."""

import json
import logging
from typing import Any

from cryptography.fernet import Fernet

from platform_api.accept import Deps, NewRun, accept_run
from platform_api.bridges.webhooks import DEFAULT_EVENTS, Route, Routes, load_routes, parse
from platform_api.db.models import WebhookEvent
from platform_api.errors import ApiError

log = logging.getLogger(__name__)


def _decide(routes: Routes, event: WebhookEvent, body: Any) -> tuple[str, Route | None, Any]:
    parsed = parse(event.source, event.event_type, body) if isinstance(body, dict) else None
    if parsed is None:
        return "ignored", None, None
    route = routes.find(event.source, parsed.match)
    if route is None:
        return "no_route", None, None
    if route.system != "platform":
        return f"for_{route.system}", None, None
    own = {account.lower() for account in routes.agent_accounts}
    if parsed.authors & own or parsed.bot_comment:
        return "own_event", None, None
    if parsed.name not in (route.events or DEFAULT_EVENTS[event.source]):
        return "ignored", None, None
    return "run", route, parsed.input


async def handle_event(deps: Deps, fernet: Fernet, event_id: str) -> None:
    """Safe to repeat: the run is keyed on the event. Raises to have the job retried."""
    if deps.settings.webhook_routes is None:
        raise RuntimeError("PLATFORM_WEBHOOK_ROUTES is not set")
    routes = load_routes(deps.settings.webhook_routes)  # read each time: no restart to reroute
    async with deps.sessions() as session:
        event = await session.get(WebhookEvent, event_id)
    assert event is not None
    if event.outcome != "received":
        return
    try:
        body = json.loads(fernet.decrypt(event.body))
    except ValueError:
        body = None
    outcome, route, input_ = _decide(routes, event, body)
    run_id = None
    if route is not None:
        assert route.tenant and route.agent
        name = f"webhook-{event.source}"
        try:
            run_id = await accept_run(
                deps,
                NewRun(
                    tenant=route.tenant,
                    agent=route.agent,
                    env=route.env,
                    input=input_,
                    subject_type="system",
                    subject_id=name,
                    caller=name,
                    caller_name=name,
                    key=event.digest,
                    trigger="webhook",
                    pilot_group=route.pilot_group,
                    tainted=True,  # issue and pull request text is external by definition
                ),
            )
        except ApiError as exc:
            if exc.status >= 500:
                raise
            outcome = f"refused_{exc.code}"
    log.info("event %s from %s: %s", event_id, event.source, outcome)
    async with deps.sessions.begin() as session:
        stored = await session.get(WebhookEvent, event_id)
        assert stored is not None
        stored.outcome, stored.run_id = outcome, run_id
