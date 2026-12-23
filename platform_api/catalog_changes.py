"""What the console may change in agent-catalog, and how it becomes a pull request."""

import hashlib
import json
import re
from collections.abc import Awaitable, Callable, Iterable
from typing import Any

import yaml
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from platform_api.auth import Principal
from platform_api.bridges.github import Repository
from platform_api.config import Settings
from platform_api.db.models import CatalogChange
from platform_api.errors import ApiError
from platform_api.tokens import pseudonym

MAX_FILES = 50
MAX_FILE_CHARS = 200_000
_SEGMENT = re.compile(r"[A-Za-z0-9_][A-Za-z0-9._-]{0,99}")

Tree = dict[str, tuple[str, str]]


def _own_skill(agent: str, skill: str, paths: Iterable[str]) -> bool:
    """The agent has this skill and nobody else does, so its test is not a shared file."""
    holders = set()
    for path in paths:
        parts = path.split("/")
        if len(parts) > 2 and parts[:2] == ["skills", skill]:
            holders.add("")  # the shared library
        elif len(parts) > 4 and parts[0] == "agents" and parts[2:4] == ["skills", skill]:
            holders.add(parts[1])
    return holders == {agent}


def editable(agent: str, path: str, paths: Iterable[str]) -> bool:
    """agent.yaml, prompt.md and skills/ of the package, the agent's evals and the tests of its
    own skills. Never code. `paths` is everything there is once the change is made."""
    parts = path.split("/")
    if not all(_SEGMENT.fullmatch(part) for part in parts) or parts[-1].lower() == "agent.py":
        return False
    if parts[:2] == ["agents", agent]:
        rest = parts[2:]
        return rest in (["agent.yaml"], ["prompt.md"]) or (len(rest) > 1 and rest[0] == "skills")
    if parts[:2] == ["evals", "skills"]:  # also when an agent is called "skills"
        return (
            len(parts) == 3
            and parts[2].endswith(".yaml")
            and _own_skill(agent, parts[2].removesuffix(".yaml"), paths)
        )
    return parts[:2] == ["evals", agent] and len(parts) > 2


def _not_found() -> ApiError:
    return ApiError(404, "agent_not_found", "agent not found")


def _mapping(content: str) -> dict[str, Any]:
    try:
        manifest = yaml.safe_load(content)
    except yaml.YAMLError as exc:
        raise ApiError(422, "invalid_agent_yaml", "agent.yaml is not YAML") from exc
    if not isinstance(manifest, dict):
        raise ApiError(422, "invalid_agent_yaml", "agent.yaml is not a mapping")
    return manifest


async def manifest_of(
    repo: Repository, tree: Tree, tenant: str, agent: str
) -> dict[str, Any] | None:
    """agent.yaml on main, None for a new agent. Another tenant's agent is not found."""
    entry = tree.get(f"agents/{agent}/agent.yaml")
    if entry is None:
        return None
    manifest = _mapping(await repo.blob(entry[1]))
    if manifest.get("tenant") != tenant:
        raise _not_found()
    return manifest


async def read_files(repo: Repository, base: str, tenant: str, agent: str) -> list[dict[str, str]]:
    tree = await repo.tree(await repo.head(base))
    if await manifest_of(repo, tree, tenant, agent) is None:
        raise _not_found()
    return [
        {"path": path, "content": await repo.blob(sha)}
        for path, (mode, sha) in sorted(tree.items())
        if mode in ("100644", "100755") and editable(agent, path, tree)
    ]


def check_files(tenant: str, agent: str, files: dict[str, str], tree: Tree, exists: bool) -> None:
    for path, content in files.items():
        details = {"path": path}
        if not editable(agent, path, [*tree, *files]):
            raise ApiError(
                422, "path_not_allowed", "this path cannot be changed from here", details=details
            )
        parts = path.split("/")
        for end in range(1, len(parts) + 1):
            if tree.get("/".join(parts[:end]), ("",))[0] in ("120000", "160000"):
                raise ApiError(
                    422, "path_not_allowed", "the path goes through a link", details=details
                )
        if len(content) > MAX_FILE_CHARS:
            raise ApiError(413, "file_too_large", "a file is too large", details=details)
    manifest = files.get(f"agents/{agent}/agent.yaml")
    if manifest is None:
        if not exists:
            raise ApiError(422, "agent_yaml_required", "a new agent needs its agent.yaml")
        return
    parsed = _mapping(manifest)
    if parsed.get("tenant") != tenant or parsed.get("agent") != agent:
        raise ApiError(422, "invalid_agent_yaml", "agent.yaml must name this agent and your tenant")


async def propose(
    sessions: async_sessionmaker[AsyncSession],
    repo: Repository,
    settings: Settings,
    person: Principal,
    key: str,
    agent: str,
    title: str,
    asked: Any,
    build: Callable[[Tree], Awaitable[dict[str, str]]],
) -> CatalogChange:
    """One Idempotency-Key, one pull request, also when asked twice at once.

    `asked` is what the request said; `build` makes the files and runs only the first time.
    """
    seed = json.dumps([person.tenant, person.caller, key]).encode()
    change_id = f"chg_{hashlib.sha256(seed).hexdigest()[:32]}"
    content = json.dumps([agent, title, asked], sort_keys=True).encode()
    request_hash = hashlib.sha256(content).hexdigest()
    # The pull request names the person, never an address.
    author = person.sub
    if "@" in author:
        secret = settings.pseudonym_key.get_secret_value()
        author = pseudonym(secret, person.tenant, "employee", person.sub)
    base = settings.catalog_branch
    async with sessions.begin() as session:
        await session.execute(
            text("SELECT pg_advisory_xact_lock(hashtextextended(:key, 0))"), {"key": change_id}
        )
        earlier = await session.get(CatalogChange, change_id)
        if earlier is not None:
            if earlier.request_hash != request_hash:
                raise ApiError(
                    409,
                    "idempotency_conflict",
                    "this Idempotency-Key was used with different content",
                )
            return earlier
        head = await repo.head(base)
        tree = await repo.tree(head)
        exists = await manifest_of(repo, tree, person.tenant, agent) is not None
        files = await build(tree)
        check_files(person.tenant, agent, files, tree, exists)
        branch = f"console/{change_id}"
        await repo.commit_branch(branch, head, files, title)
        # Backticks: a name must not notify somebody.
        body = f"Proposed in the console by `{author}` (tenant `{person.tenant}`).\n"
        number, url = await repo.open_pull(branch, base, title, body)
        change = CatalogChange(
            change_id=change_id,
            tenant=person.tenant,
            agent=agent,
            author=person.sub,
            request_hash=request_hash,
            number=number,
            url=url,
        )
        session.add(change)
    return change
