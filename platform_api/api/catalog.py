"""Catalog changes from the console: pull requests only, CI and reviewers decide."""

import hashlib
import json
from typing import Annotated, Any

from fastapi import APIRouter, Header
from pydantic import BaseModel, ConfigDict, Field, model_validator

from platform_api.api.agents import HUMAN_ROLES
from platform_api.api.deps import AgentName, PrincipalDep, Services, ServicesDep, TokenDep
from platform_api.api.runs import load_run
from platform_api.auth import Principal
from platform_api.catalog_changes import MAX_FILES, Tree, propose, read_files
from platform_api.db.models import CatalogChange, Run
from platform_api.errors import ApiError
from platform_api.test_case import case_files, draft

router = APIRouter(tags=["catalog"])


class File(BaseModel):
    model_config = ConfigDict(extra="forbid")

    path: str = Field(min_length=1, max_length=300)
    content: str


class ChangeIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    agent: str = Field(pattern=r"^[a-z][a-z0-9-]{1,62}$")
    title: str = Field(min_length=1, max_length=200, pattern=r"^[^\r\n]+$")
    files: list[File] = Field(min_length=1, max_length=MAX_FILES)

    @model_validator(mode="after")
    def _each_path_once(self) -> "ChangeIn":
        if len({f.path for f in self.files}) != len(self.files):
            raise ValueError("a path is given twice")
        return self


class Case(BaseModel):
    """The draft, rewritten. Its other fields are taken from the run, not from here."""

    model_config = ConfigDict(extra="ignore")

    input: dict[str, Any]
    state: dict[str, Any]
    expected_answer: str = Field(default="", max_length=4000)


class TestCaseIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    case: Case
    checks: list[dict[str, Any]] = Field(default=[], max_length=20)  # as in checks.yaml
    invented_data: bool = False  # the expert confirms that it holds no real customer data


class TestCaseDraft(BaseModel):
    case: dict[str, Any]
    notes: list[str]


class Change(BaseModel):
    id: str
    url: str
    status: str


class Check(BaseModel):
    name: str
    status: str
    url: str | None


class ChangeState(Change):
    checks: list[Check]


class Files(BaseModel):
    files: list[File]


class Tool(BaseModel):
    name: str
    description: str
    kind: str
    data_class: str


@router.post("/v1/catalog/changes", status_code=201)
async def create_change(
    body: ChangeIn,
    person: PrincipalDep,
    services: ServicesDep,
    idempotency_key: Annotated[str, Header(min_length=1, max_length=200)],
) -> Change:
    person.require("developer")
    if person.is_service:
        raise ApiError(403, "forbidden", "a person proposes changes")
    files = {f.path: f.content for f in body.files}

    async def build(tree: Tree) -> dict[str, str]:
        return files

    change = await propose(
        services.sessions,
        services.repository,
        services.settings,
        person,
        idempotency_key,
        body.agent,
        body.title,
        files,
        build,
    )
    return Change(id=change.change_id, url=change.url, status="open")


async def _expert_run(person: Principal, services: Services, run_id: str) -> Run:
    person.require("expert")
    person.require("content_reader")
    if person.is_service:
        raise ApiError(403, "forbidden", "content is read by a person")
    return await load_run(services, person.tenant, run_id)


@router.get("/v1/runs/{run_id}/test-case")
async def test_case_draft(
    run_id: str, person: PrincipalDep, token: TokenDep, services: ServicesDep
) -> TestCaseDraft:
    run = await _expert_run(person, services, run_id)
    repo = services.repository
    tree = await repo.tree(await repo.head(services.settings.catalog_branch))
    found = await draft(
        services.sessions, repo, tree, run, services.settings.content_store_url, token
    )
    return TestCaseDraft(case=found.case, notes=found.notes)


@router.post("/v1/runs/{run_id}/test-case", status_code=201)
async def test_case(
    run_id: str,
    body: TestCaseIn,
    person: PrincipalDep,
    token: TokenDep,
    services: ServicesDep,
    idempotency_key: Annotated[str | None, Header(min_length=1, max_length=200)] = None,
) -> Change:
    run = await _expert_run(person, services, run_id)
    if not body.invented_data:
        raise ApiError(422, "not_confirmed", "confirm that the case holds only invented data")
    if not body.case.expected_answer.strip():
        raise ApiError(422, "expected_answer_required", "write the expected answer")
    if not body.checks:
        raise ApiError(422, "check_required", "a test case needs at least one check")
    case = body.case.model_dump()
    asked = {"case": case, "checks": body.checks}
    # Without a key, the same case for the same run is the same request.
    key = idempotency_key or hashlib.sha256(json.dumps(asked, sort_keys=True).encode()).hexdigest()

    async def build(tree: Tree) -> dict[str, str]:
        return await case_files(
            services.sessions,
            services.repository,
            tree,
            run,
            services.settings.content_store_url,
            token,
            case,
            body.checks,
        )

    change = await propose(
        services.sessions,
        services.repository,
        services.settings,
        person,
        f"test-case:{run_id}:{key}",
        run.agent,
        f"test case from {run_id}",
        asked,
        build,
    )
    return Change(id=change.change_id, url=change.url, status="open")


@router.get("/v1/catalog/changes/{change_id}")
async def get_change(change_id: str, person: PrincipalDep, services: ServicesDep) -> ChangeState:
    person.require(*HUMAN_ROLES)
    async with services.sessions() as session:
        change = await session.get(CatalogChange, change_id)
    if change is None or change.tenant != person.tenant:
        raise ApiError(404, "change_not_found", "change not found")
    status, checks = await services.repository.pull(change.number)
    return ChangeState(
        id=change_id, url=change.url, status=status, checks=[Check(**c) for c in checks]
    )


@router.get("/v1/catalog/agents/{agent}/files")
async def agent_files(agent: AgentName, person: PrincipalDep, services: ServicesDep) -> Files:
    person.require(*HUMAN_ROLES)
    found = await read_files(
        services.repository, services.settings.catalog_branch, person.tenant, agent
    )
    return Files(files=[File(**f) for f in found])


@router.get("/v1/catalog/tools")
async def tools(person: PrincipalDep, services: ServicesDep) -> list[Tool]:
    person.require(*HUMAN_ROLES)
    return [Tool.model_validate(tool) for tool in services.catalog.definitions()]
