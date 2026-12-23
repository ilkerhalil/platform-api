"""Catalog changes from the console, against a GitHub that enforces the rules."""

import json
import shutil
from collections.abc import Callable, Iterator
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any

import httpx
import psycopg
import pytest
import yaml
from catalog_kit.eval.dataset import build_dataset
from catalog_kit.package import load_package
from catalog_kit.tools import load_tools

from platform_api.config import Settings
from tests.conftest import Api
from tests.fake_github import TOKEN, GitHub
from tests.fakes import World, serve

MANIFEST = "agent: triage\ntenant: acme\nevals:\n  must_pass: [core]\n"
CASES = "evals/triage/cases.jsonl"
DEV = {"sub": "dina@acme.test", "roles": ("developer",)}
EXPERT = {"sub": "emre", "roles": ("expert", "content_reader")}
STEPS: dict[str, tuple[str, dict[str, list[Any]]]] = {
    "m1": ("llm", {"input": [{"role": "user", "content": "debt of TR330006100519786457841326?"}]}),
    "t1": ("kb.search", {"arguments": [{"query": "debt"}], "result": [{"results": ["rule"]}]}),
    "m2": ("llm", {"input": [], "output": [{"role": "assistant", "content": "You owe 1."}]}),
}


@pytest.fixture
def github() -> Iterator[tuple[GitHub, str]]:
    hub = GitHub(
        {
            "agents/triage/agent.yaml": MANIFEST,
            "agents/triage/prompt.md": "Answer.\n",
            "agents/triage/agent.py": "secret code\n",
            "agents/foreign/agent.yaml": "agent: foreign\ntenant: other\n",
            CASES: '{"id": "one"}\n',
            "skills/common/SKILL.md": "shared\n",
            "agents/triage/skills/both/SKILL.md": "x\n",
            "agents/foreign/skills/theirs/SKILL.md": "x\n",
            "agents/foreign/skills/both/SKILL.md": "x\n",
            "evals/skills/common.yaml": "tools: [a]\n",
        },
        links=("agents/triage/skills/linked",),
    )
    with serve(hub.app()) as url:
        yield hub, url


@pytest.fixture
def api(
    start_api: Callable[[Settings], Api],
    make_settings: Callable[..., Settings],
    fakes: tuple[World, str],
    github: tuple[GitHub, str],
    tmp_path: Path,
) -> Api:
    token = tmp_path / "catalog-token"
    token.write_text(TOKEN + "\n")
    return start_api(
        make_settings(
            github_api_url=github[1],
            catalog_repo="acme/agent-catalog",
            catalog_token_file=token,
            content_store_url=fakes[1],
        )
    )


def propose(
    api: Api, files: dict[str, str], key: str = "k1", agent: str = "triage", **who: Any
) -> httpx.Response:
    return api.http.post(
        "/v1/catalog/changes",
        json={
            "agent": agent,
            "title": "clearer prompt",
            "files": [{"path": p, "content": c} for p, c in files.items()],
        },
        headers={**api.auth(**(who or DEV)), "Idempotency-Key": key},
    )


def test_a_change_becomes_one_pull_request(api: Api, github: tuple[GitHub, str]) -> None:
    hub = github[0]
    files = {"agents/triage/prompt.md": "Answer shortly.\n", CASES: '{"id": "two"}\n'}
    with ThreadPoolExecutor(4) as pool:
        answers = list(pool.map(lambda _: propose(api, files), range(4)))
    assert [a.status_code for a in answers] == [201] * 4, answers[0].text
    assert len({a.json()["id"] for a in answers}) == 1 and len(hub.pulls) == 1
    change = answers[0].json()
    assert change["status"] == "open" and change["url"].endswith("/pull/1")
    pull = hub.pulls[0]
    assert pull["head"]["ref"] == f"console/{change['id']}" and pull["base"] == "main"
    assert "@" not in pull["body"] and "sub_" in pull["body"]
    assert hub.proposed(1) == files and not hub.violations
    other = propose(api, {"agents/triage/prompt.md": "Else.\n"})
    assert other.json()["error"]["code"] == "idempotency_conflict"

    hub.checks = [
        {"name": "eval", "status": "completed", "conclusion": "failure", "html_url": "u"},
        {"name": "validate", "status": "in_progress", "conclusion": None, "html_url": None},
    ]
    path = f"/v1/catalog/changes/{change['id']}"
    state = api.http.get(path, headers=api.auth()).json()
    assert state["status"] == "open"
    assert [(c["name"], c["status"]) for c in state["checks"]] == [
        ("eval", "failure"),
        ("validate", "in_progress"),
    ]
    hub.pulls[0].update(state="closed", merged=True)
    assert api.http.get(path, headers=api.auth()).json()["status"] == "merged"
    assert api.http.get(path, headers=api.auth(tenant="other")).status_code == 404


@pytest.mark.parametrize(
    "path",
    [
        "agents/triage/agent.py",
        "agents/triage/skills/x/agent.py",
        "agents/triage/../foreign/agent.yaml",
        "agents/foreign/prompt.md",
        "agents/triage/notes.md",
        "agents/triage/skills/linked/SKILL.md",
        "agents/triage/skills/.git/config",
        "evals/skills/unknown.yaml",
        "evals/skills/common.yaml",
        "evals/skills/theirs.yaml",
        "evals/skills/both.yaml",
        "tools/kb.search.yaml",
        ".github/workflows/ci.yml",
        "/agents/triage/prompt.md",
        "agents/triage//prompt.md",
        "evals/triage",
    ],
)
def test_paths_that_are_refused(api: Api, github: tuple[GitHub, str], path: str) -> None:
    response = propose(api, {path: "x"})
    assert response.status_code == 422, response.text
    assert response.json()["error"]["code"] == "path_not_allowed"
    assert not github[0].pulls and not github[0].trees


def test_who_may_change_what(api: Api, github: tuple[GitHub, str]) -> None:
    prompt = {"agents/triage/prompt.md": "x"}
    assert propose(api, prompt, sub="v", roles=("viewer",)).status_code == 403
    assert propose(api, prompt, sub="s", roles=("service", "developer")).status_code == 403
    assert propose(api, prompt, tenant="other", **DEV).status_code == 404
    moved = {"agents/triage/agent.yaml": "agent: triage\ntenant: other\n"}
    assert propose(api, moved).json()["error"]["code"] == "invalid_agent_yaml"
    new = {"agents/fresh/prompt.md": "x"}
    assert propose(api, new, agent="fresh").json()["error"]["code"] == "agent_yaml_required"
    new["agents/fresh/agent.yaml"] = "agent: fresh\ntenant: acme\n"
    assert propose(api, new, agent="fresh", key="k2").status_code == 201
    assert not github[0].violations


def test_the_test_of_an_own_skill(api: Api, github: tuple[GitHub, str]) -> None:
    hub = github[0]
    test = "evals/skills/mine.yaml"
    change = {"agents/triage/skills/mine/SKILL.md": "do\n", test: "tools: [kb.search]\n"}
    assert propose(api, change).status_code == 201
    assert hub.proposed(1) == change and not hub.violations
    hub.files |= change
    assert propose(api, {test: "tools: [a]\n"}, key="k2").status_code == 201
    paths = api.http.get("/v1/catalog/agents/triage/files", headers=api.auth()).json()
    assert test in [f["path"] for f in paths["files"]]
    # an agent called "skills" gets no hold on the tests of others
    new = {"agents/skills/agent.yaml": "agent: skills\ntenant: acme\n", test: "x"}
    refused = propose(api, new, agent="skills", key="k3")
    assert refused.json()["error"]["code"] == "path_not_allowed"


def test_files_and_tools(api: Api) -> None:
    body = api.http.get("/v1/catalog/agents/triage/files", headers=api.auth()).json()
    assert [f["path"] for f in body["files"]] == [
        "agents/triage/agent.yaml",
        "agents/triage/prompt.md",
        "agents/triage/skills/both/SKILL.md",
        CASES,
    ]
    assert body["files"][1]["content"] == "Answer.\n"
    for agent, tenant in (("foreign", "acme"), ("triage", "other"), ("none", "acme")):
        path = f"/v1/catalog/agents/{agent}/files"
        assert api.http.get(path, headers=api.auth(tenant=tenant)).status_code == 404
    tools = api.http.get("/v1/catalog/tools", headers=api.auth()).json()
    assert tools and set(tools[0]) == {"name", "description", "kind", "data_class"}


def test_a_run_marked_wrong_becomes_a_test_case(
    api: Api, world: World, github: tuple[GitHub, str], db: psycopg.Connection[Any]
) -> None:
    hub = github[0]
    run_id = api.invoke().json()["run_id"]
    path = f"/v1/runs/{run_id}/test-case"
    expert = api.auth(**EXPERT)
    for roles in (("expert",), ("content_reader",), ("developer",)):
        assert api.http.get(path, headers=api.auth(roles=roles)).status_code == 403
    world.steps = STEPS
    nothing = api.http.get(path, headers=expert)
    assert (nothing.status_code, nothing.json()["error"]["code"]) == (422, "no_test_case")
    api.http.post(
        f"/v1/runs/{run_id}/feedback",
        json={"label": "wrong", "source": "expert", "reason": "not the debt"},
        headers=expert,
    )

    world.reads.clear()
    found = api.http.get(path, headers=expert)
    assert found.status_code == 200, found.text
    case, notes = found.json()["case"], found.json()["notes"]
    assert world.reads and {r["token"] for r in world.reads} == {expert["Authorization"]}
    assert {r["reason"] for r in world.reads} == {"test case from a failed run"}
    assert case["state"] == {"kb": ["rule"]} and case["expected_answer"] == ""
    assert any("not the debt" in note for note in notes)
    assert "TR330006100519786457841326" not in found.text
    assert not hub.pulls and db.execute("SELECT count(*) FROM catalog_change").fetchone() == (0,)

    invented = case | {
        "input": {"text": "How much do I owe?"},
        "state": {"kb": ["an invented limit"]},
        "expected_answer": "You owe 2.",
        "id": "chosen-by-client",
    }

    checks: list[dict[str, Any]] = [{"type": "tool_called", "tool": "kb.search"}]

    def post(changed: dict[str, Any], confirmed: bool = True) -> httpx.Response:
        body = {"case": changed, "checks": checks, "invented_data": confirmed}
        return api.http.post(path, json=body, headers=expert)

    path_checks = "evals/triage/checks.yaml"
    for wrong, code in (
        ([], "check_required"),
        ([{"type": "nonsense"}], "invalid_check"),
        ([{"type": "tool_called"}], "invalid_check"),
        ([{"type": "fields", "values": 1}], "invalid_check"),
    ):
        checks[:] = wrong
        assert post(invented).json()["error"]["code"] == code, wrong
    checks[:] = [{"type": "tool_called", "tool": "kb.search"}]

    original = case["input"]["text"]
    for changed, confirmed, code in (
        (invented, False, "not_confirmed"),
        (invented | {"expected_answer": "  "}, True, "expected_answer_required"),
        (invented | {"input": case["input"]}, True, "original_text"),
        (invented | {"input": {"text": f"Hi. {original.upper()} "}}, True, "original_text"),
        (invented | {"input": STEPS["m1"][1]["input"][0]}, True, "original_text"),
        (invented | {"state": {"kb": ["rule"]}}, True, "original_text"),
        (invented | {"expected_answer": f"To '{original}': 2."}, True, "original_text"),
    ):
        refused = post(changed, confirmed)
        assert refused.status_code == 422, refused.text
        assert refused.json()["error"]["code"] == code
    checks[:] = [{"type": "forbidden", "phrases": [original]}]
    assert post(invented).json()["error"]["code"] == "original_text"
    checks[:] = [{"type": "tool_called", "tool": "kb.search"}]
    assert not hub.pulls

    response = post(invented)
    assert response.status_code == 201, response.text
    cases = hub.proposed(1)[CASES].splitlines()
    assert cases[0] == '{"id": "one"}' and len(cases) == 2  # no notes: they quote the run
    written = json.loads(cases[-1])
    assert written["id"] == case["id"] and written["suite"] == "core"
    assert written["input"] == invented["input"] and written["state"] == invented["state"]
    assert written["expected_answer"] == "You owe 2." and written["invented_data"] is True

    assert yaml.safe_load(hub.proposed(1)[path_checks]) == {"cases": {case["id"]: checks}}
    assert post(invented).json()["id"] == response.json()["id"] and len(hub.pulls) == 1
    foreign = api.auth(tenant="other", **EXPERT)
    assert api.http.get(path, headers=foreign).status_code == 404
    assert not hub.violations


def test_not_configured_or_unreachable(
    start_api: Callable[[Settings], Api],
    make_settings: Callable[..., Settings],
    tmp_path: Path,
) -> None:
    token = tmp_path / "t"
    token.write_text(TOKEN)
    for overrides, code in (
        ({}, "catalog_not_configured"),
        (
            {
                "github_api_url": "http://127.0.0.1:1",
                "catalog_repo": "a/b",
                "catalog_token_file": token,
            },
            "catalog_unavailable",
        ),
    ):
        down = start_api(make_settings(**overrides))
        response = propose(down, {"agents/triage/prompt.md": "x"})
        assert (response.status_code, response.json()["error"]["code"]) == (503, code)


def test_the_result_passes_catalog_validate(
    api: Api, world: World, github: tuple[GitHub, str], tmp_path: Path
) -> None:
    """The real catalog files and the real catalog code, as CI runs them."""
    catalog = Path(__file__).parents[2] / "agent-catalog"
    agent = "statement-summary"
    hub = github[0]
    for folder in (f"agents/{agent}", f"evals/{agent}"):
        for file in (catalog / folder).rglob("*"):
            if file.is_file():
                hub.files[str(file.relative_to(catalog))] = file.read_text(encoding="utf-8")
    world.steps = {
        "m1": ("llm", {"input": [{"role": "user", "content": "summarise my statement please"}]}),
        "t1": (
            "card.get_statement",
            {"arguments": [{}], "result": [{"period_debt": 5.0, "due_date": "2026-01-02"}]},
        ),
    }
    who = {"sub": "emre", "tenant": "kartlar", "roles": ("expert", "content_reader")}
    run_id = api.invoke(agent=agent, tenant="kartlar", who={"tenant": "kartlar"}).json()["run_id"]
    expert = api.auth(**who)
    api.http.post(
        f"/v1/runs/{run_id}/feedback",
        json={"label": "wrong", "source": "expert"},
        headers=expert,
    )
    path = f"/v1/runs/{run_id}/test-case"
    case = api.http.get(path, headers=expert).json()["case"]
    case |= {
        "input": {"text": "What is on my statement?"},
        "expected_answer": "You owe 7.",
    }
    checks = [{"type": "fields", "values": [{"amount": 7, "tolerance": 0.01}]}]
    body = {"case": case, "checks": checks, "invented_data": True}
    response = api.http.post(path, json=body, headers=expert)
    assert response.status_code == 201, response.text

    for name in ("tools", "judges", f"agents/{agent}", f"evals/{agent}"):
        shutil.copytree(catalog / name, tmp_path / "catalog" / name)
    for file, content in hub.proposed(1).items():
        (tmp_path / "catalog" / file).write_text(content, encoding="utf-8")
    package = load_package(
        tmp_path / "catalog" / "agents" / agent, load_tools(tmp_path / "catalog" / "tools")
    )
    rows = build_dataset(package, tmp_path / "catalog" / "evals")
    added = next(row for row in rows if row["id"] == case["id"])
    assert added["expected"]["checks"][-1] == checks[0]
    before = (catalog / "evals" / agent / "checks.yaml").read_text(encoding="utf-8")
    after = hub.proposed(1)[f"evals/{agent}/checks.yaml"]
    assert set(before.splitlines()) <= set(after.splitlines())  # comments included
