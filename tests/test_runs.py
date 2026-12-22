"""API-01 (model, tenant limit, transitions) and API-02 (invoke, read, cancel)."""

import asyncio
import subprocess
import uuid
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from typing import Any

import platform_contracts
import psycopg
import pytest
from platform_contracts import IllegalTransition
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from platform_api.config import Settings
from platform_api.db.runs import transition
from tests.conftest import Api, box_auth, until
from tests.fakes import DIGEST, World


def one(db: psycopg.Connection[Any], query: str) -> Any:
    row = db.execute(query).fetchone()
    assert row
    return row[0]


def test_accept_pins_version_digest_and_pseudonym(api: Api, world: World, db: Any) -> None:
    response = api.invoke()
    assert response.status_code == 202, response.text
    run = response.json()
    platform_contracts.validate("run", run)
    assert (run["status"], run["version"], run["package_digest"]) == ("queued", "1.2.0", DIGEST)
    assert run["subject_type"] == "employee" and "alice" not in run["subject_hash"]
    # docket receives the same pseudonym, from a platform identity with the runtime role
    [resolve] = world.resolves
    assert resolve["params"]["subject"] == run["subject_hash"]
    assert resolve["params"]["subject_type"] == "employee"
    assert resolve["claims"]["roles"] == ["runtime"]
    assert one(db, "SELECT subject_id FROM subject") == "alice"
    assert one(db, "SELECT count(*) FROM procrastinate_jobs") == 1

    world.version = "2.0.0"
    assert api.run(run["run_id"])["version"] == "1.2.0"


def test_other_tenants_run_is_404_everywhere(api: Api) -> None:
    run_id = api.invoke().json()["run_id"]
    other = api.auth(tenant="globex")
    for method, path in (
        ("GET", f"/v1/runs/{run_id}"),
        ("GET", f"/v1/runs/{run_id}/events"),
        ("POST", f"/v1/runs/{run_id}:cancel"),
    ):
        response = api.http.request(method, path, headers=other)
        assert response.status_code == 404, path
        assert response.json()["error"]["status"] == 404
    assert api.http.get("/v1/runs", headers=other).json() == []
    assert api.invoke(tenant="globex").status_code == 404
    assert api.run(run_id)["status"] == "queued"


def test_illegal_transition_is_rejected(api: Api, settings: Settings) -> None:
    run_id = api.invoke().json()["run_id"]

    async def change(target: str) -> None:
        engine = create_async_engine(settings.database_url)
        try:
            async with async_sessionmaker(engine).begin() as session:
                await transition(session, "acme", run_id, target)
        finally:
            await engine.dispose()

    with pytest.raises(IllegalTransition):
        asyncio.run(change("completed"))  # queued -> completed
    assert api.run(run_id)["status"] == "queued"

    assert api.http.post(f"/v1/runs/{run_id}:cancel", headers=api.auth()).status_code == 200
    again = api.http.post(f"/v1/runs/{run_id}:cancel", headers=api.auth())
    assert again.status_code == 409 and again.json()["error"]["code"] == "illegal_transition"


def test_concurrent_changes_cannot_both_win(api: Api, db: Any) -> None:
    for _ in range(5):
        run_id = api.invoke().json()["run_id"]
        with ThreadPoolExecutor(2) as pool:
            codes = sorted(
                pool.map(
                    lambda _, run_id=run_id: (
                        api.http.post(f"/v1/runs/{run_id}:cancel", headers=api.auth()).status_code
                    ),
                    range(2),
                )
            )
        assert codes == [200, 409]


def test_run_events_cannot_be_changed(api: Api, db: psycopg.Connection[Any]) -> None:
    api.invoke()
    for query in ("UPDATE run_event SET type = 'result'", "DELETE FROM run_event"):
        with pytest.raises(psycopg.errors.RaiseException):
            db.execute(query)


def test_four_identical_concurrent_requests_make_one_run(
    api: Api, world: World, db: psycopg.Connection[Any]
) -> None:
    world.resolve_delay = 0.3  # keep all four inside accept at the same time
    with ThreadPoolExecutor(4) as pool:
        responses = list(pool.map(lambda _: api.invoke(key="same"), range(4)))
    assert [r.status_code for r in responses] == [202] * 4, [r.text for r in responses]
    assert len({r.json()["run_id"] for r in responses}) == 1
    assert one(db, "SELECT count(*) FROM run") == 1
    assert one(db, "SELECT count(*) FROM procrastinate_jobs") == 1


def test_same_key_with_other_content_is_409_and_scoped_to_the_caller(api: Api, db: Any) -> None:
    first = api.invoke(key="k1").json()["run_id"]
    assert api.invoke(key="k1").json()["run_id"] == first
    for other in (
        api.invoke(key="k1", input_={"ticket": "T-2"}),
        api.invoke(key="k1", agent="another"),
        api.invoke(key="k1", env="test"),
    ):
        assert other.status_code == 409
        assert other.json()["error"]["code"] == "idempotency_conflict"
    for who in ({"sub": "bob"}, {"tenant": "globex"}):
        response = api.invoke(key="k1", who=who, tenant=who.get("tenant", "acme"))
        assert response.status_code == 202 and response.json()["run_id"] != first


def test_concurrent_different_content_gives_one_run_and_a_conflict(
    api: Api, world: World, db: psycopg.Connection[Any]
) -> None:
    world.resolve_delay = 0.3
    with ThreadPoolExecutor(2) as pool:
        codes = sorted(
            pool.map(lambda n: api.invoke(key="k", input_={"n": n}).status_code, range(2))
        )
    assert codes == [202, 409]
    assert one(db, "SELECT count(*) FROM run") == 1


def test_replay_does_not_need_docket(api: Api, world: World) -> None:
    first = api.invoke(key="k").json()["run_id"]
    world.frozen.add("triage")
    assert api.invoke(key="k").json()["run_id"] == first


def test_allowed_callers(api: Api, world: World, db: Any) -> None:
    world.manifest["allowed_callers"] = ["portal"]
    denied = api.invoke()
    assert denied.status_code == 403
    assert denied.json()["error"]["code"] == "caller_not_allowed"
    service = {"sub": "svc", "roles": ("service",), "client_id": "portal"}
    allowed = api.invoke(who=service)
    assert allowed.status_code == 202 and allowed.json()["subject_type"] == "system"
    assert one(db, "SELECT count(*) FROM run") == 1


@pytest.mark.parametrize(
    ("setup", "agent", "status", "code"),
    [
        (lambda w: w.frozen.add("triage"), "triage", 423, "agent_frozen"),
        (lambda w: None, "unknown-agent", 404, "agent_not_found"),
        (lambda w: w.manifest.pop("package_digest"), "triage", 409, "package_digest_missing"),
    ],
)
def test_docket_refusals_create_nothing(
    api: Api,
    world: World,
    db: psycopg.Connection[Any],
    setup: Callable[[World], Any],
    agent: str,
    status: int,
    code: str,
) -> None:
    setup(world)
    response = api.invoke(agent=agent)
    assert (response.status_code, response.json()["error"]["code"]) == (status, code)
    assert one(db, "SELECT count(*) FROM run") == 0
    assert one(db, "SELECT count(*) FROM idempotency_key") == 0


def test_unreachable_docket_is_503(
    start_api: Callable[[Settings], Api], make_settings: Callable[..., Settings]
) -> None:
    api = start_api(make_settings(docket_url="http://127.0.0.1:9"))
    response = api.invoke()
    assert response.status_code == 503
    assert response.json()["error"]["code"] == "docket_unavailable"


def test_docket_refusing_the_platform_is_503_not_401(
    api: Api, world: World, db: psycopg.Connection[Any]
) -> None:
    world.resolve_error = (401, "invalid_token")
    response = api.invoke()
    assert (response.status_code, response.json()["error"]["code"]) == (503, "docket_unavailable")


def test_idempotency_key_is_required(api: Api) -> None:
    response = api.http.post("/v1/agents/acme/triage/runs", json={"input": {}}, headers=api.auth())
    assert response.status_code == 422
    assert response.json()["error"]["code"] == "invalid_request"


def test_wait_returns_202_when_time_is_up(api: Api) -> None:
    response = api.invoke(wait=1)
    assert response.status_code == 202 and response.json()["status"] == "queued"


def test_wait_returns_the_result(api: Api, world: World, worker: subprocess.Popen[bytes]) -> None:
    with ThreadPoolExecutor(1) as pool:
        waiting = pool.submit(api.invoke, wait=20)
        run_id = until(lambda: world.created)[0]
        posted = api.http.post(
            f"/v1/runs/{run_id}/result",
            json={"status": "completed", "result": {"answer": 42}, "cost_usd": 0.1},
            headers=box_auth(world, run_id),
        )
        assert posted.status_code == 204, posted.text
        response = waiting.result(timeout=10)
    assert response.status_code == 200
    run = response.json()
    assert (run["status"], run["result"], run["cost_usd"]) == ("completed", {"answer": 42}, 0.1)


def test_cancel_closes_the_box(api: Api, world: World, worker: subprocess.Popen[bytes]) -> None:
    run_id = api.invoke().json()["run_id"]
    until(lambda: run_id in world.boxes)
    response = api.http.post(f"/v1/runs/{run_id}:cancel", headers=api.auth())
    assert response.json()["status"] == "cancelled"
    assert run_id in world.deleted and run_id not in world.boxes


def test_pilot_group_comes_from_the_token_not_from_the_body(api: Api, world: World) -> None:
    def call(groups: list[str], pilot_group: str | None) -> tuple[int, Any]:
        body = {"input": {}, "env": "pilot", "pilot_group": pilot_group}
        response = api.http.post(
            "/v1/agents/acme/triage/runs",
            json=body,
            headers={**api.auth(groups=groups), "Idempotency-Key": uuid.uuid4().hex},
        )
        return response.status_code, (response.json()["error"] or {}).get("code")

    assert call([], "pilot-a") == (403, "not_in_group")
    assert call(["pilot-a"], "pilot-a") == (202, None)
    world.manifest["pilot_groups"] = ["pilot-b"]
    assert call(["pilot-a"], None) == (403, "not_in_pilot")
    assert call(["pilot-a"], "pilot-a") == (403, "not_in_pilot")
    assert call(["pilot-b"], "pilot-b") == (202, None)


@pytest.mark.parametrize("name", ["%2e%2e", "triage%3Fenv=prod", "Triage"])
def test_a_name_that_could_change_the_docket_url_is_refused(
    api: Api, world: World, name: str
) -> None:
    response = api.http.get(f"/v1/agents/acme/{name}/versions", headers=api.auth())
    assert response.status_code in (404, 422)
    assert world.docket_calls == []


def test_a_viewer_can_read_runs_but_not_start_or_cancel_them(api: Api) -> None:
    viewer = {"sub": "vera", "roles": ("viewer",)}
    run_id = api.invoke().json()["run_id"]
    assert api.run(run_id, **viewer)["status"] == "queued"
    assert api.invoke(who=viewer).status_code == 403
    response = api.http.post(f"/v1/runs/{run_id}:cancel", headers=api.auth(**viewer))
    assert response.status_code == 403
    assert api.run(run_id)["status"] == "queued"
