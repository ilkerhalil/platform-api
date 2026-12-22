"""API-06 against the fake docket; test_docket_real.py covers the real one."""

import subprocess

import jwt
import pytest

from tests.conftest import Api, until
from tests.fakes import World


def freeze(api: Api, agent: str = "triage", **who: object):  # type: ignore[no-untyped-def]
    return api.http.post(
        f"/v1/agents/acme/{agent}:freeze", json={"reason": "drill"}, headers=api.auth(**who)
    )


def test_freeze_stops_queued_and_running_runs(
    api: Api, world: World, worker: subprocess.Popen[bytes]
) -> None:
    running = api.invoke(input_={"repo": "r"}).json()["run_id"]
    until(lambda: running in world.boxes)
    queued = api.invoke(input_={"repo": "r", "n": 2}).json()["run_id"]
    untouched = api.invoke(agent="other").json()["run_id"]
    until(lambda: untouched in world.boxes)

    assert freeze(api).status_code == 200
    assert api.run(running)["status"] == "frozen"
    assert api.run(queued)["status"] == "frozen"
    assert api.run(untouched)["status"] == "running"
    assert running in world.deleted and untouched in world.boxes
    assert queued not in world.created
    assert api.invoke().status_code == 423


def test_accept_racing_a_freeze_leaves_no_queued_run(api: Api, world: World) -> None:
    from concurrent.futures import ThreadPoolExecutor

    world.resolve_delay = 0.5
    with ThreadPoolExecutor(1) as pool:
        accepting = pool.submit(api.invoke)
        until(lambda: world.resolves)  # docket has already answered "not frozen"
        assert freeze(api).status_code == 200
        run_id = accepting.result().json()["run_id"]
    assert api.run(run_id)["status"] == "frozen"


def test_the_person_reaches_docket_with_translated_roles(api: Api, world: World) -> None:
    freeze(api, sub="dora", roles=("developer",))
    api.http.post(
        "/v1/agents/acme/triage:request-unfreeze",
        params={"reason": "fixed"},
        headers=api.auth(sub="dora"),
    )
    api.http.post(
        "/v1/agents/acme/triage:unfreeze",
        params={"request_id": 7},
        headers=api.auth(sub="sam", roles=("security",)),
    )
    seen = [(c["claims"]["sub"], c["claims"]["roles"], c["params"]) for c in world.docket_calls]
    assert seen == [
        ("dora", ["publisher"], {}),
        ("dora", ["publisher"], {"reason": "fixed"}),
        ("sam", ["security"], {"request_id": "7"}),
    ]
    assert all(c["claims"]["tenants"] == ["acme"] for c in world.docket_calls)
    # signed with a key from our JWKS, and not usable as a run token
    token = world.docket_calls[0]["token"]
    keys = api.http.get("/.well-known/jwks.json").json()["keys"]
    key = jwt.PyJWK(keys[0]).key
    jwt.decode(token, key, algorithms=["ES256"], audience="docket", issuer="platform-api")
    with pytest.raises(jwt.InvalidAudienceError):
        jwt.decode(token, key, algorithms=["ES256"], audience="platform-api")


@pytest.mark.parametrize(
    ("action", "role"),
    [("freeze", "viewer"), ("request-unfreeze", "approver"), ("unfreeze", "developer")],
)
def test_roles_that_may_not_change_docket(api: Api, world: World, action: str, role: str) -> None:
    response = api.http.post(
        f"/v1/agents/acme/triage:{action}",
        json={"reason": "x"},
        headers=api.auth(roles=(role,)),
    )
    assert response.status_code == 403
    assert world.docket_calls == []


@pytest.mark.parametrize(
    ("status", "code"),
    [(409, "self_approval"), (409, "second_approver_required"), (404, "agent_not_found")],
)
def test_docket_error_codes_pass_through(api: Api, world: World, status: int, code: str) -> None:
    world.docket_answer = (status, {"error": code, "message": "no", "detail": {"a": 1}})
    response = api.http.post(
        "/v1/agents/acme/triage:unfreeze", headers=api.auth(roles=("security",))
    )
    assert response.status_code == status
    assert response.json()["error"] == {
        "code": code, "message": "no", "status": status, "details": {"a": 1}
    }  # fmt: skip


def test_reads_stay_inside_the_tenant(api: Api, world: World) -> None:
    viewer = api.auth(roles=("viewer",))
    for path in ("", "/acme/triage", "/acme/triage/versions", "/acme/triage/deployments",
                 "/acme/triage/promotions"):  # fmt: skip
        assert api.http.get(f"/v1/agents{path}", headers=viewer).status_code == 200, path
    assert api.http.get("/v1/decisions", params={"tenant": "globex"}, headers=viewer).status_code
    assert api.http.get("/v1/agents", params={"tenant": "globex"}, headers=viewer).status_code
    for call in world.docket_calls:
        assert call["params"].get("tenant", "acme") == "acme"
    count = len(world.docket_calls)
    assert api.http.get("/v1/agents/globex/triage", headers=viewer).status_code == 404
    assert freeze(api, tenant="globex").status_code == 404
    service = api.auth(roles=("service",))
    assert api.http.get("/v1/agents", headers=service).status_code == 403
    assert len(world.docket_calls) == count


def test_repeating_a_freeze_still_stops_leftover_runs(api: Api, world: World) -> None:
    run_id = api.invoke().json()["run_id"]
    world.docket_answer = (409, {"error": "already_frozen", "message": "already"})
    response = freeze(api)
    assert (response.status_code, response.json()["error"]["code"]) == (409, "already_frozen")
    assert api.run(run_id)["status"] == "frozen"
