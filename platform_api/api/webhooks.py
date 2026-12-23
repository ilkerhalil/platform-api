"""Receive, check the sender, keep the raw event, answer. The worker does the rest."""

import hashlib
import hmac
import logging
import re
import uuid
from typing import Annotated

from fastapi import APIRouter, Header, Request
from pydantic import BaseModel
from sqlalchemy.dialects.postgresql import insert

from platform_api.api.deps import Services, ServicesDep
from platform_api.bridges.webhooks import Source, signature_ok
from platform_api.db.models import WebhookEvent
from platform_api.errors import ApiError
from platform_api.queue import WEBHOOK_TASK, enqueue_side

router = APIRouter(tags=["webhooks"])

MAX_BODY_BYTES = 5 * 1024 * 1024
_SECRET_PATH = re.compile(r"(/v1/webhooks/jira/)[^\s?]+")


class Received(BaseModel):
    event_id: str
    duplicate: bool


class RedactSecretPath(logging.Filter):
    """The secret address of a Jira webhook must not reach the access log."""

    def filter(self, record: logging.LogRecord) -> bool:
        if isinstance(record.args, tuple):
            record.args = tuple(
                _SECRET_PATH.sub(r"\1***", a) if isinstance(a, str) else a for a in record.args
            )
        return True


async def _body(request: Request) -> bytes:
    body = bytearray()
    async for chunk in request.stream():
        body += chunk
        if len(body) > MAX_BODY_BYTES:
            raise ApiError(413, "event_too_large", "the event is too large")
    return bytes(body)


async def _store(services: Services, source: str, event_type: str, body: bytes) -> Received:
    # The body identifies the event: a redelivery, or a replay with other headers, is the same.
    digest = hashlib.sha256(body).hexdigest()
    event_id = f"evt_{uuid.uuid4().hex}"
    async with services.sessions.begin() as session:
        stored = await session.scalar(
            insert(WebhookEvent)
            .values(
                event_id=event_id,
                source=source,
                digest=digest,
                event_type=event_type,
                body=services.fernet.encrypt(body),
                outcome="received",
            )
            .on_conflict_do_nothing(index_elements=["source", "digest"])
            .returning(WebhookEvent.event_id)
        )
        if stored is None:
            return Received(event_id=digest, duplicate=True)
        await enqueue_side(services.queue, session, WEBHOOK_TASK, event_id=event_id)
    return Received(event_id=event_id, duplicate=False)


@router.post("/v1/webhooks/{source}", status_code=202)
async def receive(
    source: Source,
    request: Request,
    services: ServicesDep,
    x_hub_signature_256: Annotated[str | None, Header()] = None,
    x_hub_signature: Annotated[str | None, Header()] = None,
    x_github_event: Annotated[str, Header(max_length=100)] = "",
) -> Received:
    settings = services.settings
    if source == "github":
        secret, signature = settings.github_webhook_secret, x_hub_signature_256
    else:
        secret, signature = settings.jira_webhook_secret, x_hub_signature
        if settings.jira_webhook_mode != "signature":
            raise ApiError(404, "not_found", "Jira events use the secret address")
    if secret is None:
        raise ApiError(503, "webhook_not_configured", f"no secret is set for {source}")
    body = await _body(request)
    if not signature_ok(secret.get_secret_value(), body, signature):
        raise ApiError(401, "invalid_signature", "the signature is missing or wrong")
    return await _store(services, source, x_github_event if source == "github" else "", body)


@router.post("/v1/webhooks/jira/{address}", status_code=202)
async def receive_at_secret_address(
    address: str, request: Request, services: ServicesDep
) -> Received:
    """For Jira versions that cannot sign: the address itself is the secret."""
    settings = services.settings
    secret = settings.jira_webhook_secret
    if settings.jira_webhook_mode != "secret_path" or secret is None:
        raise ApiError(404, "not_found", "Not Found")
    if not hmac.compare_digest(address.encode(), secret.get_secret_value().encode()):
        raise ApiError(404, "not_found", "Not Found")
    return await _store(services, "jira", "", await _body(request))
