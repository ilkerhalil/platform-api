"""Agent calls agent: the ceiling, the child run, its budget and its end with the parent."""

from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from typing import Any

import httpx
import jwt
import psycopg
import pytest

from platform_api.config import Settings
from tests.conftest import Api, Workers, box_auth, until
from tests.fakes import World


@pytest.fixture(autouse=True)
def peer_manifest(world: World) -> None:
    world.manifest["tools"] = ["agent.peer_call"]
    world.manifest["owner"] = "cards"
    world.manifest["model_policy"] = {"budget_usd_per_task": 1.0}


def gateway(api: Api) -> dict[str, str]:
    return api.auth(sub="policy-service", roles=("service",), tenant="platform")


def started(api: Api, world: World, **kwargs: Any) -> str:
    response = api.invoke(**kwargs)
    assert response.status_code == 202, response.text
    run_id = str(response.json()["run_id"])
    until(lambda: run_id in world.requests)
    return run_id


def ceiling(api: Api, run_id: str, *scopes: str) -> int:
    return api.http.post(
        f"/v1/runs/{run_id}:ceiling", json={"scopes": list(scopes)}, headers=gateway(api)
    ).status_code


def call(
    api: Api, run_id: str, agent: str = "helper", key: str = "k1", wait: int = 0, text: Any = "q"
) -> httpx.Response:
    return api.http.post(
        f"/v1/runs/{run_id}/children",
        params={"wait": wait} if wait else {},
        json={"agent": agent, "input": text, "call_key": key},
        headers=gateway(api),
    )


def claims(world: World, run_id: str) -> dict[str, Any]:
    token = world.requests[run_id]["run_token"]
    decoded: dict[str, Any] = jwt.decode(token, options={"verify_signature": False})
    return decoded


def finish(api: Api, world: World, run_id: str, **body: Any) -> None:
    response = api.http.post(
        f"/v1/runs/{run_id}/result",
        json={"status": "completed", **body},
        headers=box_auth(world, run_id),
    )
    assert response.status_code == 204, response.text


def test_a_child_runs_for_the_same_person_under_the_parents_ceiling(
    api: Api, world: World, workers: Workers, db: psycopg.Connection[Any]
) -> None:
    workers.start()
    parent = started(api, world)
    assert world.requests[parent]["limits"]["budget_usd"] == 0.5  # half is for calls

    assert call(api, parent).json()["error"]["code"] == "no_scope_ceiling"
    assert api.http.post(
        f"/v1/runs/{parent}:ceiling", json={"scopes": []}, headers=api.auth()
    ).status_code == 403  # fmt: skip
    assert ceiling(api, parent, "kb:read", "agent:call") == 204
    api.http.post(f"/v1/runs/{parent}:taint", headers=gateway(api))

    response = call(api, parent)
    assert response.status_code == 202, response.text
    child = response.json()
    above = api.run(parent)
    assert child["parent_run_id"] == parent and child["chain"] == ["triage", "helper"]
    assert child["trigger"] == "agent" and child["trace_id"] == above["trace_id"]
    assert (child["subject_hash"], child["env"]) == (above["subject_hash"], above["env"])
    until(lambda: child["run_id"] in world.requests)
    token = claims(world, child["run_id"])
    assert token["scope_ceiling"] == ["agent:call", "kb:read"]
    assert token["sub"] == claims(world, parent)["sub"] and token["chain"] == child["chain"]
    assert "scope_ceiling" not in claims(world, parent)
    limits = world.requests[child["run_id"]]["limits"]
    assert limits["budget_usd"] == 0.5 and limits["max_seconds"] <= 900
    row = db.execute("SELECT tainted FROM run WHERE run_id = %s", (child["run_id"],)).fetchone()
    assert row == (True,)

    # it may not ask for approval
    note = {"tool": "note.add", "arguments": {"text": "x"}, "tool_call_id": "c"}
    suspended = api.http.post(
        f"/v1/runs/{child['run_id']}:suspend",
        json={"approvals": [note]},
        headers=box_auth(world, child["run_id"]),
    )
    assert suspended.json()["error"]["code"] == "child_read_only"

    finish(api, world, child["run_id"], result={"answer": "42"}, cost_usd=0.1)
    again = call(api, parent, wait=5)  # the same call_key: the same child, with its answer
    assert again.status_code == 200
    assert (again.json()["run_id"], again.json()["result"]) == (child["run_id"], {"answer": "42"})
    assert call(api, parent, text="other").status_code == 409

    # what the first child did not spend is there for the next
    second = call(api, parent, key="k2").json()
    until(lambda: second["run_id"] in world.requests)
    assert world.requests[second["run_id"]]["limits"]["budget_usd"] == 0.4
    assert call(api, parent, key="k3").json()["error"]["code"] == "budget_exhausted"


def test_two_calls_at_once_make_one_child(
    api: Api, world: World, workers: Workers, db: psycopg.Connection[Any]
) -> None:
    workers.start()
    parent = started(api, world)
    ceiling(api, parent)
    for key in ("a", "b"):
        with ThreadPoolExecutor(4) as pool:
            answers = list(pool.map(lambda _, k=key: call(api, parent, key=k), range(4)))
        if key == "a":
            assert [a.status_code for a in answers] == [202] * 4
            assert len({a.json()["run_id"] for a in answers}) == 1
            finish_id = answers[0].json()["run_id"]
            until(lambda r=finish_id: r in world.requests)
            finish(api, world, finish_id)
    assert db.execute("SELECT count(*) FROM run WHERE trigger = 'agent'").fetchone() == (2,)


def test_loop_depth_and_allowed_callers(api: Api, world: World, workers: Workers) -> None:
    workers.start()
    parent = started(api, world)
    ceiling(api, parent)
    assert call(api, parent, agent="triage").json()["error"]["code"] == "chain_loop"

    world.manifest["allowed_callers"] = ["alice"]
    refused = call(api, parent)
    assert (refused.status_code, refused.json()["error"]["code"]) == (403, "caller_not_allowed")
    world.manifest["allowed_callers"] = ["agent:triage"]
    assert call(api, parent).json()["error"]["code"] == "caller_not_allowed"
    world.manifest["allowed_callers"] = ["alice", "agent:triage"]
    child = call(api, parent).json()["run_id"]
    del world.manifest["allowed_callers"]
    until(lambda: child in world.requests)

    ceiling(api, child)
    assert call(api, child, agent="third").json()["error"]["code"] == "chain_too_deep"
    assert call(api, child, agent="triage").json()["error"]["code"] == "chain_loop"
    world.frozen.add("other")
    assert call(api, parent, agent="other", key="k9").status_code == 423
    assert api.http.post(
        f"/v1/runs/{parent}/children",
        json={"agent": "helper", "input": "q", "call_key": "k"},
        headers=api.auth(),
    ).status_code == 403  # fmt: skip
    assert call(api, f"run_{'0' * 32}").status_code == 404


def test_parents_holding_every_slot_do_not_deadlock(
    start_api: Callable[[Settings], Api],
    make_settings: Callable[..., Settings],
    workers: Workers,
    world: World,
    db: psycopg.Connection[Any],
) -> None:
    # two team slots and two worker slots, all taken by parents that wait
    config = make_settings(max_running_per_team=2, worker_concurrency=2)
    workers.config = config
    workers.start()
    api = start_api(config)
    # parents and children name the same repository: a child must not queue behind its parent
    repos = [{"repo": "r0"}, {"repo": "r1"}]
    parents = [started(api, world, input_=repo) for repo in repos]
    world.manifest["model_policy"] = {"budget_usd_per_task": 0.2}  # what a child may get
    children = []
    for parent, repo in zip(parents, repos, strict=True):
        ceiling(api, parent)
        first = call(api, parent, key="one", text=repo).json()["run_id"]
        second = call(api, parent, key="two", text=repo).json()["run_id"]
        children.append((first, second))
    for first, _ in children:
        until(lambda r=first: r in world.requests)
    # one at a time per parent runs on its slot
    assert not any(second in world.requests for _, second in children)
    for first, second in children:
        finish(api, world, first)
        until(lambda r=second: r in world.requests)
        finish(api, world, second)
    for parent in parents:
        finish(api, world, parent)
    states = db.execute("SELECT DISTINCT status, slot FROM run").fetchall()
    assert states == [("completed", False)]


@pytest.mark.parametrize(
    ("end", "expected"), [("cancel", "cancelled"), ("freeze", "frozen"), ("fail", "cancelled")]
)
def test_children_end_with_their_parent(
    api: Api, world: World, workers: Workers, end: str, expected: str
) -> None:
    workers.start()
    parent = started(api, world)
    ceiling(api, parent)
    child = call(api, parent).json()["run_id"]
    until(lambda: child in world.requests)
    if end == "cancel":
        api.http.post(f"/v1/runs/{parent}:cancel", headers=api.auth())
    elif end == "freeze":
        api.http.post("/v1/agents/acme/triage:freeze", json={"reason": "test"}, headers=api.auth())
    else:
        world.boxes[parent]["phase"] = "failed"  # a time limit ends the parent the same way
    until(lambda: api.run(child)["status"] == expected)
    until(lambda: child in world.deleted)
    assert call(api, parent, key="late").json()["error"]["code"] == "run_not_active"


def test_a_child_is_checked_like_any_run(
    api: Api, world: World, workers: Workers, db: psycopg.Connection[Any]
) -> None:
    workers.start()
    parent = started(api, world)
    assert ceiling(api, parent, "kb:read") == 204
    world.manifest["input_schema"] = {"type": "object", "required": ["ticket"]}
    world.manifest["limits"] = {"max_seconds": 30, "max_steps": 4}

    refused = call(api, parent, text="synthetic-value-7731")

    assert refused.status_code == 422 and refused.json()["error"]["code"] == "invalid_input"
    assert "synthetic-value-7731" not in refused.text
    child = call(api, parent, key="k2", text={"ticket": "T-2"})
    assert child.status_code == 202, child.text
    row = db.execute(
        "SELECT max_seconds, max_steps FROM run WHERE run_id = %s", (child.json()["run_id"],)
    ).fetchone()
    assert row == (30, 4)
