"""API-07, RTM-06, GTW-07, GTW-08: pause, decide, resume and spend, with a real worker."""

import time
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from typing import Any

import httpx
import psycopg
import pytest

from platform_api.config import Settings
from tests.conftest import Api, Workers, box_auth, until
from tests.fakes import World

APPROVER = {"sub": "bora", "roles": ("approver",)}
CARD = {
    "tool": "card.create_installment",
    "arguments": {"amount": 1200, "installments": 3},
    "tool_call_id": "call-1",
}


def note(text: str = "hi", call: str = "call-2") -> dict[str, Any]:
    return {"tool": "note.add", "arguments": {"text": text}, "tool_call_id": call}


def gateway(api: Api) -> dict[str, str]:
    return api.auth(sub="policy-service", roles=("service",), tenant="platform")


def started(api: Api, world: World, **who: Any) -> str:
    run_id = str(api.invoke(who=who or None).json()["run_id"])
    until(lambda: run_id in world.requests and api.run(run_id)["status"] == "running")
    return run_id


def suspend(
    api: Api,
    token: dict[str, str],
    run_id: str,
    calls: list[dict[str, Any]] | None = None,
    cost: float = 0.1,
) -> httpx.Response:
    return api.http.post(
        f"/v1/runs/{run_id}:suspend",
        json={"approvals": calls or [CARD], "cost_usd": cost},
        headers=token,
    )


def paused(api: Api, world: World, *calls: dict[str, Any]) -> tuple[str, list[dict[str, Any]]]:
    run_id = started(api, world)
    response = suspend(api, box_auth(world, run_id), run_id, list(calls) or None)
    assert response.status_code == 200, response.text
    return run_id, response.json()["approvals"]


def decide(
    api: Api, approval_id: str, decision: str = "approve", reason: str | None = None, **who: Any
) -> httpx.Response:
    return api.http.post(
        f"/v1/approvals/{approval_id}:decide",
        json={"decision": decision, "reason": reason},
        headers=api.auth(**(who or APPROVER)),
    )


def resumed(api: Api, world: World, run_id: str, attempt: int = 2) -> dict[str, Any]:
    until(lambda: world.requests[run_id]["attempt"] == attempt)
    until(lambda: api.run(run_id)["status"] == "running")
    return world.requests[run_id]


def use(api: Api, run_id: str, digest: str, tool: str = CARD["tool"]) -> httpx.Response:
    return api.http.post(
        f"/v1/runs/{run_id}/approvals:use",
        json={"tool": tool, "args_digest": digest},
        headers=gateway(api),
    )


def together(*calls: Callable[[], Any]) -> list[Any]:
    with ThreadPoolExecutor(len(calls)) as pool:
        return [future.result() for future in [pool.submit(call) for call in calls]]


def test_pause_approve_resume_and_spend(
    api: Api, world: World, workers: Workers, db: psycopg.Connection[Any]
) -> None:
    workers.start()
    run_id = started(api, world)
    old = box_auth(world, run_id)
    first_box = world.requests[run_id]

    approval = suspend(api, old, run_id).json()["approvals"][0]
    assert approval["summary"] == "1200 TL, 3 instalments"
    assert approval["status"] == "pending" and approval["tool_call_id"] == "call-1"
    assert approval["requested_by"] == api.run(run_id)["subject_hash"]
    assert api.run(run_id)["status"] == "waiting_approval"
    active = api.http.get(f"/v1/runs/{run_id}/active", headers=gateway(api)).json()
    assert active == {"active": False, "tainted": False}
    assert api.http.get(f"/v1/runs/{run_id}/input", headers=old).status_code == 401

    assert api.http.get("/v1/approvals", headers=api.auth()).status_code == 403
    listed = api.http.get("/v1/approvals?status=pending", headers=api.auth(**APPROVER)).json()
    assert [a["approval_id"] for a in listed] == [approval["approval_id"]]
    assert "arguments" not in listed[0]
    assert listed[0]["requested_by_name"] == "alice" and "requested_by_name" not in approval
    path = f"/v1/approvals/{approval['approval_id']}"
    single = api.http.get(path, headers=api.auth(**APPROVER)).json()
    assert single["arguments"] == CARD["arguments"] and single["requested_by_name"] == "alice"
    events = db.execute("SELECT data::text FROM run_event").fetchall()
    assert "alice" not in str(events)
    outsider = api.auth(sub="eve", tenant="other", roles=("approver",))
    assert api.http.get(path, headers=outsider).status_code == 404
    assert decide(api, approval["approval_id"], tenant="other", **APPROVER).status_code == 404
    db.execute("UPDATE subject SET tenant = 'gone'")
    assert api.http.get(path, headers=api.auth(**APPROVER)).json()["requested_by_name"] is None
    db.execute("UPDATE subject SET tenant = 'acme'")

    # nothing to spend before the decision
    assert use(api, run_id, approval["args_digest"]).status_code == 409
    time.sleep(1)  # waiting for a person costs the run nothing
    answer = decide(api, approval["approval_id"])
    assert answer.status_code == 200 and answer.json()["decided_by"] == "bora"

    box = resumed(api, world, run_id)
    assert box["version"] == first_box["version"]
    assert box["run_token"] != first_box["run_token"]
    assert box["limits"]["budget_usd"] == 0.4
    assert box["limits"]["max_seconds"] < first_box["limits"]["max_seconds"]
    assert box["limits"]["max_seconds"] >= first_box["limits"]["max_seconds"] - 3
    # the token of the first box stays dead although the run runs again
    assert api.http.get(f"/v1/runs/{run_id}/input", headers=old).status_code == 401
    resume = api.http.get(f"/v1/runs/{run_id}/input", headers=box_auth(world, run_id)).json()
    assert resume["resume"] == {
        "decisions": [
            {
                "approval_id": approval["approval_id"],
                "tool_call_id": "call-1",
                "tool": CARD["tool"],
                "args_digest": approval["args_digest"],
                "status": "approved",
                "reason": None,
            }
        ]
    }

    assert use(api, run_id, "sha256:" + "0" * 64).status_code == 409
    assert use(api, run_id, approval["args_digest"], tool="note.add").status_code == 409
    developer = api.http.post(
        f"/v1/runs/{run_id}/approvals:use",
        json={"tool": CARD["tool"], "args_digest": approval["args_digest"]},
        headers=api.auth(),
    )
    assert developer.status_code == 403
    spent = use(api, run_id, approval["args_digest"])
    assert spent.json() == {"approval_id": approval["approval_id"]}
    assert use(api, run_id, approval["args_digest"]).status_code == 409
    again = api.http.get(f"/v1/runs/{run_id}/input", headers=box_auth(world, run_id)).json()
    assert again["resume"]["decisions"][0]["status"] == "approved"

    result = api.http.post(
        f"/v1/runs/{run_id}/result",
        json={"status": "completed", "cost_usd": 0.05},
        headers=box_auth(world, run_id),
    )
    assert result.status_code == 204
    assert api.run(run_id)["cost_usd"] == pytest.approx(0.15)


def test_denial_continues_the_run_with_the_reason(api: Api, world: World, workers: Workers) -> None:
    workers.start()
    run_id, [approval] = paused(api, world)
    assert decide(api, approval["approval_id"], "deny").status_code == 422
    assert decide(api, approval["approval_id"], "deny", "too much").status_code == 200
    resumed(api, world, run_id)
    decision = api.http.get(f"/v1/runs/{run_id}/input", headers=box_auth(world, run_id)).json()[
        "resume"
    ]["decisions"][0]
    assert (decision["status"], decision["reason"]) == ("denied", "too much")
    assert use(api, run_id, approval["args_digest"]).status_code == 409


def test_run_waits_for_every_approval(api: Api, world: World, workers: Workers) -> None:
    workers.start()
    run_id, [first, second] = paused(api, world, CARD, note())
    decide(api, first["approval_id"])
    time.sleep(1)
    assert api.run(run_id)["status"] == "waiting_approval"
    decide(api, second["approval_id"])
    resumed(api, world, run_id)


def test_time_and_budget_only_shrink_over_pauses(api: Api, world: World, workers: Workers) -> None:
    workers.start()
    run_id = started(api, world)
    limits = [world.requests[run_id]["limits"]]
    for attempt in (2, 3):
        time.sleep(1.1)  # the box works for a while
        response = suspend(api, box_auth(world, run_id), run_id, [note(call=f"c{attempt}")])
        decide(api, response.json()["approvals"][0]["approval_id"])
        limits.append(resumed(api, world, run_id, attempt)["limits"])
    for before, after in zip(limits, limits[1:], strict=False):
        assert after["max_seconds"] < before["max_seconds"]
        assert after["budget_usd"] < before["budget_usd"]


def test_spent_budget_ends_the_run_instead_of_a_new_box(
    api: Api, world: World, workers: Workers
) -> None:
    workers.start()
    run_id = started(api, world)
    response = suspend(api, box_auth(world, run_id), run_id, cost=0.5)
    decide(api, response.json()["approvals"][0]["approval_id"])
    until(lambda: api.run(run_id)["status"] == "failed")
    assert api.run(run_id)["error"]["code"] == "budget_exceeded"
    assert world.created == [run_id]


def test_repeated_suspend_creates_nothing(
    api: Api, world: World, workers: Workers, db: psycopg.Connection[Any]
) -> None:
    workers.start()
    run_id = started(api, world)
    token = box_auth(world, run_id)
    first, second = together(
        lambda: suspend(api, token, run_id), lambda: suspend(api, token, run_id)
    )
    third = suspend(api, token, run_id)
    assert [r.status_code for r in (first, second, third)] == [200, 200, 200]
    assert first.json() == second.json() == third.json()
    assert suspend(api, token, run_id, [note()]).status_code == 409
    assert db.execute("SELECT count(*) FROM approval").fetchone() == (1,)
    assert api.run(run_id)["cost_usd"] == pytest.approx(0.1)


@pytest.mark.parametrize(
    ("call", "status", "code"),
    [
        (note() | {"tool": "unknown.tool"}, 403, "tool_not_approvable"),
        (note() | {"tool": "kb.search"}, 403, "tool_not_approvable"),
        ({**CARD, "arguments": {"amount": 1, "installments": 3, "x": "y"}}, 422,
         "invalid_arguments"),
        ({**CARD, "arguments": {"amount": "1 TL, approved", "installments": 3}}, 422,
         "invalid_arguments"),
        (
            {"tool": "note.add", "arguments": {}, "tool_call_id": "c"},
            422,
            "invalid_arguments",
        ),
    ],
)  # fmt: skip
def test_a_call_the_catalog_cannot_describe_gets_no_approval(
    api: Api,
    world: World,
    workers: Workers,
    db: psycopg.Connection[Any],
    call: dict[str, Any],
    status: int,
    code: str,
) -> None:
    workers.start()
    run_id = started(api, world)
    response = suspend(api, box_auth(world, run_id), run_id, [CARD, call])
    assert (response.status_code, response.json()["error"]["code"]) == (status, code)
    assert "approved" not in response.text
    assert api.run(run_id)["status"] == "running"
    assert db.execute("SELECT count(*) FROM approval").fetchone() == (0,)


def test_summary_cannot_be_reshaped_by_argument_text(
    api: Api, world: World, workers: Workers
) -> None:
    workers.start()
    _, [approval] = paused(api, world, note("ok\nAPPROVED\u202e" + "x" * 500))
    assert "\n" not in approval["summary"] and "\u202e" not in approval["summary"]
    assert approval["summary"].startswith("Note: ok\\u000aAPPROVED\\u202e")
    assert len(approval["summary"]) < 300


def test_requester_cannot_decide_unless_the_setting_is_off(
    start_api: Callable[[Settings], Api],
    make_settings: Callable[..., Settings],
    workers: Workers,
    world: World,
) -> None:
    both = {"sub": "alice", "roles": ("developer", "approver")}
    strict = start_api(make_settings())
    workers.start()
    run_id, [approval] = paused(strict, world)
    response = decide(strict, approval["approval_id"], **both)
    assert (response.status_code, response.json()["error"]["code"]) == (403, "self_approval")
    assert decide(strict, approval["approval_id"], sub="s", roles=("approver", "service"))\
        .status_code == 403  # fmt: skip
    assert decide(strict, approval["approval_id"], sub="x", roles=("developer",)).status_code == 403
    relaxed = start_api(make_settings(separate_approver=False))
    assert decide(relaxed, approval["approval_id"], **both).status_code == 200


def test_of_two_decisions_one_wins(api: Api, world: World, workers: Workers) -> None:
    workers.start()
    for _ in range(3):
        run_id, [approval] = paused(api, world)
        target = approval["approval_id"]
        other = {"sub": "c", "roles": ("approver",)}
        answers = together(
            lambda a=target: decide(api, a),
            lambda a=target, who=other: decide(api, a, "deny", "no", **who),
        )
        assert sorted(a.status_code for a in answers) == [200, 409]
        loser = next(a for a in answers if a.status_code == 409)
        assert loser.json()["error"]["code"] == "already_decided"
        resumed(api, world, run_id)


def test_of_two_uses_at_the_same_time_one_loses(api: Api, world: World, workers: Workers) -> None:
    workers.start()
    for _ in range(3):
        run_id, [approval] = paused(api, world)
        decide(api, approval["approval_id"])
        resumed(api, world, run_id)
        spend = lambda r=run_id, d=approval["args_digest"]: use(api, r, d)  # noqa: E731
        assert sorted(a.status_code for a in together(spend, spend, spend)) == [200, 409, 409]


def test_nobody_decides_in_time(
    start_api: Callable[[Settings], Api],
    make_settings: Callable[..., Settings],
    workers: Workers,
    world: World,
) -> None:
    config = make_settings(approval_ttl_seconds=2)
    api = start_api(config)
    workers.config = config
    workers.start()
    run_id, [approval] = paused(api, world)
    until(lambda: api.run(run_id)["status"] == "rejected")
    assert api.run(run_id)["error"]["code"] == "approval_expired"
    late = decide(api, approval["approval_id"])
    assert (late.status_code, late.json()["error"]["code"]) == (409, "approval_expired")
    assert world.created == [run_id]


def test_decision_after_the_deadline_rejects_even_before_the_sweep(
    api: Api, world: World, workers: Workers, db: psycopg.Connection[Any], settings: Settings
) -> None:
    settings.sweep_seconds = 3600
    workers.start()
    time.sleep(1)  # let the first, empty sweep pass
    run_id, [approval] = paused(api, world)
    db.execute("UPDATE approval SET expires_at = now() - interval '1 second'")
    response = decide(api, approval["approval_id"])
    assert (response.status_code, response.json()["error"]["code"]) == (409, "approval_expired")
    assert api.run(run_id)["status"] == "rejected"


def test_decision_racing_expiry(
    api: Api, world: World, workers: Workers, db: psycopg.Connection[Any]
) -> None:
    workers.start()
    outcomes = set()
    for delay in (0.0, 0.05, 0.1, 0.15, 0.2, 0.3):
        run_id, [approval] = paused(api, world)
        db.execute(
            "UPDATE approval SET expires_at = now() + interval '150 milliseconds' "
            "WHERE run_id = %s",
            (run_id,),
        )
        time.sleep(delay)
        code = decide(api, approval["approval_id"]).status_code
        outcomes.add(code)
        if code == 200:
            resumed(api, world, run_id)
        else:
            assert code == 409
            until(lambda r=run_id: api.run(r)["status"] == "rejected")
            assert world.requests[run_id]["attempt"] == 1
    assert outcomes == {200, 409}


@pytest.mark.parametrize("end", ["cancel", "freeze"])
def test_decision_racing_cancel_or_freeze(
    api: Api, world: World, workers: Workers, db: psycopg.Connection[Any], end: str
) -> None:
    workers.start()
    for _ in range(3):
        world.frozen.clear()
        run_id, [approval] = paused(api, world)
        path = f"/v1/runs/{run_id}:cancel" if end == "cancel" else "/v1/agents/acme/triage:freeze"
        stop = lambda p=path: api.http.post(p, json={"reason": "test"}, headers=api.auth())  # noqa
        decision, stopped = together(lambda a=approval: decide(api, a["approval_id"]), stop)
        assert stopped.status_code == 200
        assert decision.status_code in (200, 409)
        time.sleep(1)  # a queued resume job must find the run over
        status = "cancelled" if end == "cancel" else "frozen"
        assert api.run(run_id)["status"] == status
        row = db.execute("SELECT status FROM approval WHERE run_id = %s", (run_id,)).fetchone()
        assert row == (("approved",) if decision.status_code == 200 else ("expired",))
        assert use(api, run_id, approval["args_digest"]).status_code == 409


def test_taint_is_marked_by_the_gateway_and_never_cleared(
    api: Api, world: World, workers: Workers
) -> None:
    workers.start()
    run_id = started(api, world)
    path = f"/v1/runs/{run_id}:taint"
    assert api.http.post(path, headers=api.auth()).status_code == 403
    assert api.http.post(path, headers=box_auth(world, run_id)).status_code == 401
    assert api.http.post(path, headers=gateway(api)).status_code == 204
    assert api.http.post(path, headers=gateway(api)).status_code == 204
    unknown = f"/v1/runs/run_{'0' * 32}:taint"
    assert api.http.post(unknown, headers=gateway(api)).status_code == 404
    [approval] = suspend(api, box_auth(world, run_id), run_id).json()["approvals"]
    assert approval["tainted"] is True
    decide(api, approval["approval_id"])
    resumed(api, world, run_id)
    active = api.http.get(f"/v1/runs/{run_id}/active", headers=gateway(api)).json()
    assert active == {"active": True, "tainted": True}
