"""What a run was asked, read and answered, for the people allowed to see it."""

from typing import Annotated

from fastapi import APIRouter, Header
from pydantic import BaseModel

from platform_api.api.deps import PrincipalDep, ServicesDep, TokenDep
from platform_api.errors import ApiError

router = APIRouter(tags=["content"])


class Source(BaseModel):
    title: str
    text: str


class Content(BaseModel):
    question: str | None
    sources: list[Source]
    answer: str | None


@router.get("/v1/runs/{run_id}/content")
async def content(
    run_id: str,
    person: PrincipalDep,
    token: TokenDep,
    services: ServicesDep,
    x_read_reason: Annotated[str | None, Header(max_length=500)] = None,
) -> Content:
    if person.is_service:
        raise ApiError(403, "forbidden", "content is read by a person")
    headers = {"Authorization": f"Bearer {token}"}
    if x_read_reason:
        headers["X-Read-Reason"] = x_read_reason
    return Content.model_validate(await services.content.conversation(run_id, headers))
