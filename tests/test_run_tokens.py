"""API-04: run tokens, rotation, the active check and what must never be logged."""

import logging
from collections.abc import Callable
from pathlib import Path
from typing import Any

import jwt
import platform_contracts
import pytest

from platform_api.config import Settings
from platform_api.tokens import Signer
from platform_api.worker.tasks import box_request
from tests.conftest import Api, Workers, box_auth, until, write_ec_key
from tests.fakes import World


def started(api: Api, world: World) -> str:
    run_id: str = api.invoke().json()["run_id"]
    until(lambda: run_id in world.requests)
    return run_id


def verify(api: Api, token: str) -> dict[str, Any]:
    """What a resource server does with our JWKS."""
    keys = {k["kid"]: k for k in api.http.get("/.well-known/jwks.json").json()["keys"]}
    key = jwt.PyJWK(keys[jwt.get_unverified_header(token)["kid"]])
    claims: dict[str, Any] = jwt.decode(
        token, key.key, algorithms=["ES256"], audience="agent-gateway", issuer="platform-api"
    )
    return claims


def test_token_claims(api: Api, world: World, workers: Workers) -> None:
    workers.start()
    run_id = started(api, world)
    token = world.requests[run_id]["run_token"]
    claims = verify(api, token)
    platform_contracts.validate("run-token", claims)
    run = api.run(run_id)
    assert claims["run_id"] == run_id and claims["sub"] == run["subject_hash"]
    assert 895 <= claims["exp"] - claims["iat"] <= 900


def test_rotation_does_not_cut_a_running_run(
    start_api: Callable[[Settings], Api],
    make_settings: Callable[..., Settings],
    workers: Workers,
    world: World,
    tmp_path: Path,
) -> None:
    old = make_settings()
    before = start_api(old)
    workers.start()
    run_id = started(before, world)

    new_key = write_ec_key(tmp_path / "new.pem")
    after = start_api(
        make_settings(
            run_token_key_file=new_key, run_token_previous_key_files=[old.run_token_key_file]
        )
    )
    keys = after.http.get("/.well-known/jwks.json").json()["keys"]
    assert len(keys) == 2 and all("d" not in key for key in keys)
    old_token = world.requests[run_id]["run_token"]
    verify(after, old_token)
    response = after.http.get(f"/v1/runs/{run_id}/input", headers=box_auth(world, run_id))
    assert response.json() == {"input": {"ticket": "T-1"}, "resume": None}

    # once the old key is dropped its tokens stop working
    dropped = start_api(make_settings(run_token_key_file=new_key))
    response = dropped.http.get(f"/v1/runs/{run_id}/input", headers=box_auth(world, run_id))
    assert response.status_code == 401


def test_box_calls_need_the_token_of_this_live_run(
    api: Api, world: World, workers: Workers, tmp_path: Path
) -> None:
    workers.start()
    run_id, other = started(api, world), started(api, world)
    path = f"/v1/runs/{run_id}/input"
    assert api.http.get(path, headers=box_auth(world, other)).status_code == 403
    assert api.http.get(path, headers=api.auth()).status_code == 401
    forger = Signer(write_ec_key(tmp_path / "forger.pem"), [])
    claims = jwt.decode(world.requests[run_id]["run_token"], options={"verify_signature": False})
    forged = forger.run_token(
        {k: v for k, v in claims.items() if k not in ("iat", "exp", "jti")}, claims["exp"]
    )
    assert api.http.get(path, headers={"Authorization": f"Bearer {forged}"}).status_code == 401
    # a run token is not a user token
    assert api.http.get("/v1/runs", headers=box_auth(world, run_id)).status_code == 401


def test_finished_run_is_inactive_and_its_token_refused(
    api: Api, world: World, workers: Workers
) -> None:
    workers.start()
    run_id = started(api, world)
    gateway = api.auth(sub="policy-service", roles=("service",), tenant="platform")
    active = f"/v1/runs/{run_id}/active"
    assert api.http.get(active, headers=gateway).json() == {"active": True, "tainted": False}
    assert api.http.get(active, headers=api.auth()).status_code == 403

    api.http.post(f"/v1/runs/{run_id}:cancel", headers=api.auth())
    assert api.http.get(active, headers=gateway).json() == {"active": False, "tainted": False}
    response = api.http.get(f"/v1/runs/{run_id}/input", headers=box_auth(world, run_id))
    assert response.status_code == 401
    assert response.json()["error"]["code"] == "run_finished"
    unknown = f"/v1/runs/run_{'0' * 32}/active"
    assert api.http.get(unknown, headers=gateway).status_code == 404


def test_run_token_is_never_logged(
    api: Api, world: World, workers: Workers, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.DEBUG)
    workers.start()
    run_id = started(api, world)
    token = world.requests[run_id]["run_token"]
    api.http.get(f"/v1/runs/{run_id}/input", headers=box_auth(world, run_id))
    api.http.get(f"/v1/runs/{run_id}/input", headers={"Authorization": f"Bearer {token}x"})
    api.http.post(
        f"/v1/runs/{run_id}/events", json={"events": token}, headers=box_auth(world, run_id)
    )
    api.http.post(f"/v1/runs/{run_id}:cancel", headers=api.auth())
    until(lambda: run_id in world.deleted)
    signature = token.rsplit(".", 1)[1]
    assert signature not in caplog.text
    assert signature not in workers.log.read_text()
    assert "Starting job" in workers.log.read_text()  # the worker log was really captured


def test_box_request_never_outlives_the_run_limit(settings: Settings) -> None:
    from datetime import UTC, datetime

    from platform_api.db.models import Run

    run = Run(
        run_id="run_" + "1" * 32, tenant="acme", agent="triage", version="1.0.0",
        package_digest="sha256:" + "b" * 64, env="pilot", subject_type="system",
        subject_hash="sub_x", chain=["triage"], trace_id="2" * 32, pilot_group=None,
        max_seconds=60, max_steps=5, budget_usd=1.0,
        attempt_started_at=datetime(2030, 1, 1, tzinfo=UTC), attempt=1, seconds_used=0, cost_usd=0,
    )  # fmt: skip
    signer = Signer(settings.run_token_key_file, [])
    token = box_request(signer, run)["run_token"]
    claims = jwt.decode(token, options={"verify_signature": False})
    assert claims["exp"] == int(datetime(2030, 1, 1, tzinfo=UTC).timestamp()) + 60
