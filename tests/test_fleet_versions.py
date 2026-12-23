"""The version comparison and the team budgets of the fleet view."""

from collections.abc import Callable
from typing import Any

import psycopg
from fastapi import FastAPI, Request, Response

from platform_api.config import Settings
from tests.conftest import Api
from tests.fakes import World, serve


def test_versions_side_by_side(api: Api, world: World, db: psycopg.Connection[Any]) -> None:
    ids = []
    for version in ("1.9.0", "1.9.0", "1.9.0", "1.10.0"):
        world.version = version
        ids.append(api.invoke().json()["run_id"])
    for run_id, status, seconds in zip(
        ids, ("completed", "completed", "failed", "running"), (10, 30, 20, 0), strict=True
    ):
        db.execute(
            "UPDATE run SET status = %s, seconds_used = %s, cost_usd = 0.5, started_at = now() "
            "WHERE run_id = %s",
            (status, seconds, run_id),
        )
    for run_id, label, source in (
        (ids[0], "wrong", "user"),
        (ids[1], "correct", "user"),
        (ids[2], "wrong", "judge"),  # a judge is not a person
    ):
        db.execute(
            "INSERT INTO feedback (feedback_id, tenant, run_id, agent, version, label, source, "
            "author) VALUES (%s, 'acme', %s, 'triage', '1.9.0', %s, %s, 'a')",
            (f"fb_{run_id}", run_id, label, source),
        )
    world.docket_answer = (
        200,
        {"versions": [{"semver": "1.9.0", "success_rate": 0.8}, {"semver": "2.0.0"}]},
    )
    response = api.http.get("/v1/fleet/triage/versions", headers=api.auth())
    assert response.status_code == 200, response.text
    newest, ten, nine = response.json()["versions"]
    assert [newest["version"], ten["version"], nine["version"]] == ["2.0.0", "1.10.0", "1.9.0"]
    assert (newest["runs"], newest["success_rate"], newest["p50_seconds"]) == (0, None, None)
    assert (ten["runs"], ten["success_rate"], ten["wrong_feedback_ratio"]) == (1, None, None)
    assert (nine["runs"], nine["completed"], nine["failed"]) == (3, 2, 1)
    assert round(nine["success_rate"], 3) == 0.667 and nine["cost_usd"] == 1.5
    assert (nine["p50_seconds"], nine["p95_seconds"]) == (20, 29)
    assert (nine["wrong_feedback_ratio"], nine["last_eval_score"]) == (0.5, 0.8)

    foreign = api.http.get("/v1/fleet/triage/versions", headers=api.auth(tenant="other"))
    assert sum(v["runs"] for v in foreign.json()["versions"]) == 0
    world.docket_answer = (404, {"error": "not_found"})
    assert api.http.get("/v1/fleet/none/versions", headers=api.auth()).status_code == 404


def test_team_budget_and_spend(
    start_api: Callable[[Settings], Api],
    make_settings: Callable[..., Settings],
    world: World,
) -> None:
    proxy = FastAPI()

    @proxy.get("/team/info")
    def team(team_id: str, request: Request) -> Any:
        assert request.headers["authorization"] == "Bearer test-litellm-key"
        if team_id != "cards":
            return Response(status_code=404)
        return {"team_info": {"max_budget": 120.0, "spend": 12.5}}

    world.agents = [
        {"name": "triage", "owner_team": "cards", "active_version": None},
        {"name": "other", "owner_team": "loans", "active_version": None},
    ]
    with serve(proxy) as url:
        api = start_api(make_settings(litellm_url=url, litellm_api_key="test-litellm-key"))
        other, triage = api.http.get("/v1/fleet", headers=api.auth()).json()["agents"]
    assert (triage["team_budget_usd"], triage["team_spend_usd"]) == (100, 12.5)
    assert (other["team_budget_usd"], other["team_spend_usd"]) == (None, None)
