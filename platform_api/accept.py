"""Accepting a run, whoever asks: an API caller, a webhook or a flow."""

import hashlib
import json
import uuid
from dataclasses import dataclass
from typing import Any, Protocol

import procrastinate
from sqlalchemy import func, select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from platform_api.bridges.docket import DocketClient
from platform_api.children import child_fields, split_budget
from platform_api.config import Settings
from platform_api.db.models import IdempotencyKey, Run, Subject
from platform_api.db.runs import append_event, get_run, lock_agent, lock_team, now
from platform_api.dispatch import BACKGROUND, make_ready
from platform_api.errors import ApiError
from platform_api.manifest_limits import check_input, lowered
from platform_api.tokens import pseudonym


class Deps(Protocol):
    settings: Settings
    sessions: async_sessionmaker[AsyncSession]
    queue: procrastinate.App
    docket: DocketClient


@dataclass(frozen=True)
class NewRun:
    tenant: str
    agent: str
    env: str
    input: dict[str, Any]
    subject_type: str
    subject_id: str
    caller: str  # scope of the key
    caller_name: str  # what the manifest's allowed_callers is checked against
    key: str
    trigger: str = "api"
    pilot_group: str | None = None
    tainted: bool = False
    priority: int = BACKGROUND
    parent_run_id: str | None = None  # set: an agent calls another agent

    @property
    def request_hash(self) -> str:
        content = {name: getattr(self, name) for name in ("agent", "env", "input", "pilot_group")}
        return hashlib.sha256(json.dumps(content, sort_keys=True).encode()).hexdigest()


async def replayed(session: AsyncSession, request: NewRun) -> str | None:
    """The run of an earlier request with the same key; 409 when its content differed."""
    existing = await session.get(IdempotencyKey, (request.tenant, request.caller, request.key))
    if existing is None:
        return None
    if existing.request_hash != request.request_hash:
        raise ApiError(
            409,
            "idempotency_conflict",
            "this Idempotency-Key was used with different content",
            run_id=existing.run_id,
        )
    return existing.run_id


async def _check_daily_limit(
    session: AsyncSession, settings: Settings, tenant: str, team: str
) -> None:
    await lock_team(session, tenant, team)  # concurrent requests are counted one by one
    midnight = now().replace(hour=0, minute=0, second=0, microsecond=0)
    today = await session.scalar(
        select(func.count()).where(
            Run.tenant == tenant, Run.team == team, Run.created_at >= midnight
        )
    )
    if (today or 0) >= settings.daily_limit(team):
        raise ApiError(429, "team_daily_limit", "the team has used up its runs for today (UTC)")


async def accept_run(deps: Deps, request: NewRun) -> str:
    """Write the run, its key and its job in one transaction; return the run_id."""
    async with deps.sessions() as session:
        earlier = await replayed(session, request)
    if earlier is not None:
        return earlier
    tenant, agent = request.tenant, request.agent
    subject = pseudonym(
        deps.settings.pseudonym_key.get_secret_value(),
        tenant,
        request.subject_type,
        request.subject_id,
    )
    async with deps.sessions.begin() as session:
        await lock_agent(session, tenant, agent, shared=True)
        resolved = await deps.docket.resolve(
            tenant, agent, request.env, request.subject_type, subject
        )
        manifest = resolved["manifest"]
        parent = None
        if request.parent_run_id:
            parent = await get_run(session, tenant, request.parent_run_id, for_update=True)
            assert parent is not None
            twin = await replayed(session, request)  # it may have committed while we waited
            if twin is not None:
                return twin
        allowed = manifest.get("allowed_callers")
        if parent is None and allowed and request.caller_name not in allowed:
            raise ApiError(403, "caller_not_allowed", "caller is not in allowed_callers")
        pilots = manifest.get("pilot_groups")
        if request.env == "pilot" and pilots and request.pilot_group not in pilots:
            raise ApiError(403, "not_in_pilot", "the agent is limited to its pilot groups")
        check_input(manifest, request.input)
        max_seconds = lowered(manifest, "max_seconds", deps.settings.max_seconds)
        max_steps = lowered(manifest, "max_steps", deps.settings.max_steps)
        digest = manifest.get("package_digest") or manifest.get("content_digest")
        if not digest:
            raise ApiError(
                409, "package_digest_missing", "the active version has no package_digest"
            )

        team = str(manifest.get("owner") or agent)
        await _check_daily_limit(session, deps.settings, tenant, team)
        run_id = f"run_{uuid.uuid4().hex}"
        claimed = await session.scalar(
            insert(IdempotencyKey)
            .values(
                tenant=tenant,
                caller=request.caller,
                key=request.key,
                request_hash=request.request_hash,
                run_id=run_id,
            )
            .on_conflict_do_nothing()
            .returning(IdempotencyKey.run_id)
        )
        if claimed is None:  # an identical request committed while we were resolving
            winner = await replayed(session, request)
            assert winner is not None
            return winner
        await session.execute(
            insert(Subject)
            .values(
                pseudonym=subject,
                tenant=tenant,
                subject_type=request.subject_type,
                subject_id=request.subject_id,
            )
            .on_conflict_do_nothing()
        )
        budget, peer_budget = split_budget(
            manifest["model_policy"]["budget_usd_per_task"], manifest.get("tools") or []
        )
        columns: dict[str, Any] = dict(
            run_id=run_id,
            tenant=tenant,
            agent=agent,
            version=resolved["version"],
            package_digest=digest,
            env=request.env,
            status="queued",
            subject_type=request.subject_type,
            subject_hash=subject,
            trigger=request.trigger,
            chain=[agent],
            trace_id=uuid.uuid4().hex,
            pilot_group=request.pilot_group,
            tainted=request.tainted,
            input=request.input,
            max_seconds=max_seconds,
            max_steps=max_steps,
            budget_usd=budget,
            peer_budget_usd=peer_budget,
            caller_name=request.caller_name,
            team=team,
            priority=request.priority,
        )
        if parent is not None:
            columns |= await child_fields(
                session, deps.settings, parent, agent, request.caller_name, manifest
            )
            # The parent's remaining time and the agent's own limit both apply.
            columns["max_seconds"] = min(columns["max_seconds"], max_seconds)
        run = Run(**columns)
        session.add(run)
        await session.flush()
        await append_event(session, run_id, "status", {"status": "queued"})
        await make_ready(session, deps.queue, deps.settings, run)
    return run_id
