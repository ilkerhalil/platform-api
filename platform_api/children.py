"""An agent calling another one (CONTRACTS.md "Agent calls agent"): what a child run may be."""

import math
from typing import Any

from platform_contracts import TERMINAL
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from platform_api.config import Settings
from platform_api.db.models import Run
from platform_api.db.runs import now
from platform_api.errors import ApiError

PEER_TOOL = "agent.peer_call"
MAX_CHAIN = 2  # agents in one chain
CHILD_TRIGGER = "agent"


def split_budget(budget: float, tools: list[str]) -> tuple[float, float]:
    """(for the run itself, for all the agents it calls)."""
    return (budget / 2, budget / 2) if PEER_TOOL in tools else (budget, 0.0)


async def child_fields(
    session: AsyncSession,
    settings: Settings,
    parent: Run,
    agent: str,
    caller_name: str,
    manifest: dict[str, Any],
) -> dict[str, Any]:
    """The columns a child takes from its parent. The caller holds the parent's row lock, so
    two children cannot spend the same money."""
    if parent.status != "running":
        raise ApiError(409, "run_not_active", "the calling run is not running")
    if agent in parent.chain:
        raise ApiError(403, "chain_loop", f"{agent} is already in the chain")
    if len(parent.chain) >= MAX_CHAIN:
        raise ApiError(403, "chain_too_deep", f"a chain holds {MAX_CHAIN} agents at most")
    allowed = manifest.get("allowed_callers")
    if allowed and not {caller_name, f"agent:{parent.agent}"} <= set(allowed):
        raise ApiError(403, "caller_not_allowed", "caller is not in allowed_callers")
    if parent.own_scopes is None:
        raise ApiError(403, "no_scope_ceiling", "the caller's scopes were not stored")

    children = (
        await session.scalars(
            select(Run).where(Run.parent_run_id == parent.run_id, Run.trigger == CHILD_TRIGGER)
        )
    ).all()
    reserved = sum(c.cost_usd if c.status in TERMINAL else c.budget_usd for c in children)
    budget = round(
        min(manifest["model_policy"]["budget_usd_per_task"], parent.peer_budget_usd - reserved), 9
    )
    if budget <= 0:
        raise ApiError(403, "budget_exhausted", "nothing is left for calling other agents")

    assert parent.attempt_started_at is not None
    used = parent.seconds_used + (now() - parent.attempt_started_at).total_seconds()
    seconds = min(settings.max_seconds, parent.max_seconds - math.ceil(used))
    if seconds < 1:
        raise ApiError(409, "run_not_active", "the calling run has no time left")

    ceiling = set(parent.own_scopes)
    if parent.scope_ceiling is not None:
        ceiling &= set(parent.scope_ceiling)
    return {
        "parent_run_id": parent.run_id,
        "chain": [*parent.chain, agent],
        "trace_id": parent.trace_id,
        "tainted": parent.tainted,
        "scope_ceiling": sorted(ceiling),
        "budget_usd": budget,
        "peer_budget_usd": 0.0,
        "max_seconds": seconds,
    }
