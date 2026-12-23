"""Feedback on runs. Sources are kept apart: a judge's score is never a person's label."""

import uuid
from datetime import datetime
from typing import Annotated, Literal

from fastapi import APIRouter, Query
from pydantic import AwareDatetime, BaseModel, ConfigDict, Field
from sqlalchemy import func, select
from sqlalchemy.dialects.postgresql import insert

from platform_api.api.deps import PrincipalDep, ServicesDep
from platform_api.api.runs import load_run
from platform_api.auth import Principal
from platform_api.db.models import Feedback
from platform_api.errors import ApiError
from platform_api.queue import SCORE_TASK, enqueue_side

router = APIRouter(tags=["feedback"])

Label = Literal["correct", "wrong"]
Source = Literal["user", "expert", "rule", "judge"]
ErrorType = Literal[
    "wrong_answer", "missing_information", "wrong_source", "wrong_action", "unsafe", "other"
]


class FeedbackIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    label: Label
    source: Source
    reason: str | None = Field(default=None, min_length=1, max_length=2000)
    error_type: ErrorType | None = None


class FeedbackOut(BaseModel):
    feedback_id: str
    run_id: str
    agent: str
    version: str
    label: Label
    source: Source
    reason: str | None
    error_type: ErrorType | None
    created_at: datetime


def _check_source(person: Principal, source: Source) -> None:
    if person.is_service:
        allowed = source in ("rule", "judge")
    else:
        allowed = source == "user" or (source == "expert" and "expert" in person.roles)
    if not allowed:
        raise ApiError(403, "source_not_allowed", f"you may not write {source} feedback")


@router.post("/v1/runs/{run_id}/feedback", status_code=201)
async def add_feedback(
    run_id: str, body: FeedbackIn, person: PrincipalDep, services: ServicesDep
) -> FeedbackOut:
    _check_source(person, body.source)
    run = await load_run(services, person.tenant, run_id)
    values = {
        "label": body.label,
        "reason": body.reason,
        "error_type": body.error_type,
    }
    async with services.sessions.begin() as session:
        # A second opinion of the same author replaces the first.
        row = (
            await session.scalars(
                insert(Feedback)
                .values(
                    feedback_id=f"fb_{uuid.uuid4().hex}",
                    tenant=person.tenant,
                    run_id=run_id,
                    agent=run.agent,
                    version=run.version,
                    source=body.source,
                    author=person.sub,
                    **values,
                )
                .on_conflict_do_update(
                    index_elements=["run_id", "source", "author"],
                    set_={**values, "created_at": func.now()},
                )
                .returning(Feedback),
                execution_options={"populate_existing": True},
            )
        ).one()
        if services.settings.langfuse_url:
            await enqueue_side(services.queue, session, SCORE_TASK, feedback_id=row.feedback_id)
    return FeedbackOut.model_validate(row, from_attributes=True)


@router.get("/v1/feedback")
async def list_feedback(
    person: PrincipalDep,
    services: ServicesDep,
    label: Label | None = None,
    source: Source | None = None,
    agent: str | None = None,
    since: AwareDatetime | None = None,
    limit: Annotated[int, Query(ge=1, le=1000)] = 200,
) -> list[FeedbackOut]:
    query = select(Feedback).where(Feedback.tenant == person.tenant)
    if label:
        query = query.where(Feedback.label == label)
    if source:
        query = query.where(Feedback.source == source)
    if agent:
        query = query.where(Feedback.agent == agent)
    if since:
        query = query.where(Feedback.created_at >= since)
    async with services.sessions() as session:
        rows = await session.scalars(query.order_by(Feedback.created_at.desc()).limit(limit))
        return [FeedbackOut.model_validate(row, from_attributes=True) for row in rows]
