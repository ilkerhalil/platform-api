"""A run becomes a test case in a pull request (CAT-08). The draft itself is agent-catalog's."""

import asyncio
import json
import re
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import httpx
import yaml
from catalog_kit.eval.checks import check_definition_problems
from catalog_kit.failure import Draft, PlatformSource, draft_case
from catalog_kit.package import Package
from catalog_kit.tools import CatalogError
from platform_contracts import mask_value
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from platform_api.bridges.github import Repository
from platform_api.catalog_changes import Tree, manifest_of
from platform_api.db.models import Feedback, Run
from platform_api.errors import ApiError


class _Source(PlatformSource):
    """The stored steps come from the content store, read with the person's token (which records
    the read); what is wrong with the run comes from our own tables."""

    def __init__(
        self, url: str, token: str, wrong: list[dict[str, Any]], failed: list[dict[str, Any]]
    ) -> None:
        super().__init__("http://unused.invalid", "", url, token)
        self._wrong, self._failed = wrong, failed

    def wrong(self, agent: str, since: str | None = None) -> list[dict[str, Any]]:
        return self._wrong

    def failed(self, agent: str, since: str | None = None) -> list[dict[str, Any]]:
        return self._failed


async def _source(
    sessions: async_sessionmaker[AsyncSession], run: Run, url: str, token: str
) -> _Source:
    async with sessions() as session:
        labels = await session.scalars(
            select(Feedback).where(Feedback.run_id == run.run_id, Feedback.label == "wrong")
        )
        wrong = [
            {
                "run_id": f.run_id,
                "source": f.source,
                "reason": f.reason,
                "error_type": f.error_type,
            }
            for f in labels
        ]
    failed = [{"run_id": run.run_id, "error": run.error}] if run.status == "failed" else []
    return _Source(url, token, wrong, failed)


def _draft(source: _Source, package: Package, run_id: str) -> Draft:
    try:
        return draft_case(source, package, run_id)
    except CatalogError as exc:
        raise ApiError(422, "no_test_case", "; ".join(exc.problems)) from exc
    except httpx.HTTPStatusError as exc:
        status = exc.response.status_code
        if status == 403:
            raise ApiError(403, "forbidden", "the role content_reader is required") from exc
        if status == 404:
            raise ApiError(404, "content_not_found", "no content for this run") from exc
        raise ApiError(503, "content_store_unavailable", "the content store failed") from exc
    except httpx.HTTPError as exc:
        raise ApiError(
            503, "content_store_unavailable", "the content store cannot be reached"
        ) from exc
    finally:
        source.platform.close()
        source.content.close()


async def draft(
    sessions: async_sessionmaker[AsyncSession],
    repo: Repository,
    tree: Tree,
    run: Run,
    content_url: str | None,
    token: str,
) -> Draft:
    """The case as the run happened. It holds what a customer wrote, so it is never stored."""
    if not content_url:
        raise ApiError(503, "content_store_unavailable", "no content store is set")
    manifest = await manifest_of(repo, tree, run.tenant, run.agent)
    if manifest is None:
        raise ApiError(404, "agent_not_found", "the agent is not in the catalog")
    source = await _source(sessions, run, content_url, token)
    package = Package(Path(run.agent), manifest, "")
    return await asyncio.to_thread(_draft, source, package, run.run_id)


def _texts(value: Any) -> Iterator[str]:
    """Every string in it, comparable: masked, one case, single spaces."""
    if isinstance(value, str):
        yield " ".join(str(mask_value(value)).split()).casefold()
    elif isinstance(value, dict):
        for item in value.values():
            yield from _texts(item)
    elif isinstance(value, list):
        for item in value:
            yield from _texts(item)


def _check_rewritten(
    original: dict[str, Any], case: dict[str, Any], checks: list[dict[str, Any]]
) -> None:
    """The question and the texts of the tool data must be invented, and the originals may not
    come back in the answer or the checks. Codes of up to three letters (a currency) and values
    without letters (dates, amounts) may stay."""
    answer = [case["expected_answer"], checks]
    for old_part, new_part, label, shortest in (
        (original["input"], case["input"], "the question", 1),
        (original["state"], case["state"], "a tool text", 4),
        ([original["input"], original["state"]], answer, "a text in the answer or the checks", 4),
    ):
        old = [t for t in _texts(old_part) if len(t) >= shortest]
        new = list(_texts(new_part))
        for text in old:
            if any(c.isalpha() for c in text) and any(text in candidate for candidate in new):
                raise ApiError(422, "original_text", f"{label} is still the original of the run")


async def case_files(
    sessions: async_sessionmaker[AsyncSession],
    repo: Repository,
    tree: Tree,
    run: Run,
    content_url: str | None,
    token: str,
    rewritten: dict[str, Any],
    checks: list[dict[str, Any]],
) -> dict[str, str]:
    """evals/<agent>/cases.jsonl with the expert's case added, and its checks in checks.yaml.
    Of the draft only the id, the suite and the tags are used; its notes quote the run and stay
    out."""
    manifest = await manifest_of(repo, tree, run.tenant, run.agent)
    if manifest is not None:
        _check_checks(checks, manifest.get("output_schema"))
    original = (await draft(sessions, repo, tree, run, content_url, token)).case
    _check_rewritten(original, rewritten, checks)
    # `catalog validate` refuses a drafted case until a person has confirmed this.
    case = original | mask_value(rewritten) | {"invented_data": True}
    path = f"evals/{run.agent}/cases.jsonl"
    old = await repo.blob(tree[path][1]) if path in tree else ""
    if f'"{case["id"]}"' in old:
        raise ApiError(409, "case_exists", "this run is already a test case")
    if old and not old.endswith("\n"):
        old += "\n"
    checks_path = f"evals/{run.agent}/checks.yaml"
    rules = await repo.blob(tree[checks_path][1]) if checks_path in tree else ""
    return {
        path: old + json.dumps(case, ensure_ascii=False) + "\n",
        checks_path: _add_checks(rules, case["id"], mask_value(checks)),
    }


def _check_checks(checks: list[dict[str, Any]], output_schema: Any) -> None:
    try:
        problems = [p for c in checks for p in check_definition_problems(c, output_schema)]
    except TypeError as exc:  # a value of a shape the check does not take
        raise ApiError(422, "invalid_check", "a check is not well formed") from exc
    if problems:
        raise ApiError(422, "invalid_check", "; ".join(problems)[:500])


def _add_checks(text: str, case_id: str, checks: list[dict[str, Any]]) -> str:
    """Written into the text, not dumped again: the comments of the file stay."""
    lines = text.splitlines()
    at = next(
        (i for i, line in enumerate(lines) if re.match(r"cases:\s*(\{\}\s*)?(#.*)?$", line)), None
    )
    if at is None:
        lines.append("cases:")
        at = len(lines) - 1
    lines[at] = lines[at].replace("{}", "").rstrip()
    below = (re.match(r"( +)[^ #]", line) for line in lines[at + 1 :])
    indent = next((m.group(1) for m in below if m), "  ")
    block = [f"{indent}{case_id}:"]
    block += [f"{indent}- {json.dumps(c, ensure_ascii=False)}" for c in checks]
    lines[at + 1 : at + 1] = block
    result = "\n".join(lines) + "\n"
    try:
        old = yaml.safe_load(text) or {}
        expected = old | {"cases": (old.get("cases") or {}) | {case_id: checks}}
        written = yaml.safe_load(result)
    except (yaml.YAMLError, TypeError, AttributeError):
        written, expected = None, {}
    if written != expected:
        raise ApiError(422, "checks_yaml_unsupported", "add this case to checks.yaml by hand")
    return result
