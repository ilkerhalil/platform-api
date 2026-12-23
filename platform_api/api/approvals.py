"""Approvals for people, and the gateway's use of them."""

import json
from typing import Annotated, Any, Literal

from fastapi import APIRouter, Query
from platform_contracts.models.approval import Approval as ApprovalOut
from pydantic import BaseModel, ConfigDict, Field, model_validator
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from platform_api.api.deps import PrincipalDep, ServicesDep
from platform_api.db.approvals import approval_out, decide, use_approval
from platform_api.db.models import Approval, Subject
from platform_api.errors import ApiError
from platform_api.tokens import pseudonym

router = APIRouter(tags=["approvals"])

READERS = ("approver", "security")
Status = Literal["pending", "approved", "denied", "expired", "used"]


class ApprovalView(ApprovalOut):
    """For the people who decide. The requester's name leaves the platform only here."""

    requested_by_name: str | None


class ApprovalDetail(ApprovalView):
    arguments: dict[str, Any]


class DecideIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    decision: Literal["approve", "deny"]
    reason: str | None = Field(default=None, min_length=1, max_length=500)

    @model_validator(mode="after")
    def _deny_needs_reason(self) -> "DecideIn":
        if self.decision == "deny" and self.reason is None:
            raise ValueError("a denial needs a reason")
        return self


class UseIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    tool: str = Field(min_length=1, max_length=200)
    args_digest: str = Field(pattern="^sha256:[0-9a-f]{64}$")


class UseOut(BaseModel):
    approval_id: str


async def _names(session: AsyncSession, tenant: str, rows: list[Approval]) -> dict[str, str]:
    query = select(Subject.pseudonym, Subject.subject_id).where(
        Subject.tenant == tenant, Subject.pseudonym.in_({row.requested_by for row in rows})
    )
    return {alias: name for alias, name in await session.execute(query)}


@router.get("/v1/approvals")
async def list_approvals(
    person: PrincipalDep,
    services: ServicesDep,
    status: Status | None = None,
    limit: Annotated[int, Query(ge=1, le=200)] = 100,
) -> list[ApprovalView]:
    person.require(*READERS)
    query = select(Approval).where(Approval.tenant == person.tenant)
    if status:
        query = query.where(Approval.status == status)
    async with services.sessions() as session:
        query = query.order_by(Approval.created_at.desc()).limit(limit)
        rows = list(await session.scalars(query))
        names = await _names(session, person.tenant, rows)
    return [
        ApprovalView(
            **approval_out(row, services.fernet).model_dump(),
            requested_by_name=names.get(row.requested_by),
        )
        for row in rows
    ]


@router.get("/v1/approvals/{approval_id}")
async def get_approval(
    approval_id: str, person: PrincipalDep, services: ServicesDep
) -> ApprovalDetail:
    person.require(*READERS)
    async with services.sessions() as session:
        row = await session.get(Approval, approval_id)
        if row is None or row.tenant != person.tenant:
            raise ApiError(404, "approval_not_found", "approval not found")
        names = await _names(session, person.tenant, [row])
    return ApprovalDetail(
        **approval_out(row, services.fernet).model_dump(),
        requested_by_name=names.get(row.requested_by),
        arguments=json.loads(services.fernet.decrypt(row.arguments)),
    )


@router.post("/v1/approvals/{approval_id}:decide")
async def decide_approval(
    approval_id: str, body: DecideIn, person: PrincipalDep, services: ServicesDep
) -> ApprovalOut:
    person.require("approver")
    if person.is_service:
        raise ApiError(403, "forbidden", "only a person decides")
    key = services.settings.pseudonym_key.get_secret_value()
    row = await decide(
        services.sessions,
        services.queue,
        person.tenant,
        approval_id,
        approve=body.decision == "approve",
        decided_by=person.sub,
        decider_pseudonym=pseudonym(key, person.tenant, "employee", person.sub),
        reason=body.reason,
        settings=services.settings,
    )
    return approval_out(row, services.fernet)


@router.post("/v1/runs/{run_id}/approvals:use")
async def use(run_id: str, body: UseIn, person: PrincipalDep, services: ServicesDep) -> UseOut:
    person.require("service")
    approval_id = await use_approval(services.sessions, run_id, body.tool, body.args_digest)
    return UseOut(approval_id=approval_id)
