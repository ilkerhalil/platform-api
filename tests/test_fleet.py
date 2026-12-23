"""GET /v1/fleet and the run list filters the console uses."""

from typing import Any

import psycopg

from tests.conftest import Api
from tests.fakes import World


def test_fleet_joins_runs_with_docket(api: Api, world: World, db: psycopg.Connection[Any]) -> None:
    world.agents = [
        {"name": "triage", "owner_team": "cards", "active_version": "1.2.0"},
        {"name": "idle", "owner_team": "loans", "active_version": None},
    ]
    world.details = {"triage": {"active": {"criticality": "high", "success_rate": 0.9}}}
    ids = [api.invoke().json()["run_id"] for _ in range(4)]
    for run_id, status, cost in zip(
        ids, ("completed", "failed", "cancelled", "completed"), (0.1, 0.2, 0.3, 5.0), strict=True
    ):
        db.execute(
            "UPDATE run SET status = %s, cost_usd = %s WHERE run_id = %s", (status, cost, run_id)
        )
    db.execute(
        "UPDATE run SET created_at = now() - interval '40 days' WHERE run_id = %s", (ids[3],)
    )
    api.invoke(who={"tenant": "other"}, tenant="other")

    body = api.http.get("/v1/fleet", headers=api.auth()).json()
    idle, triage = body["agents"]
    assert idle == {
        "agent": "idle", "owner": "loans", "risk": None, "published_version": None, "runs": 0,
        "completed": 0, "failed": 0, "cost_usd": 0, "last_run_at": None, "last_eval_score": None,
        "team_budget_usd": None, "team_spend_usd": None,
    }  # fmt: skip
    assert (triage["runs"], triage["completed"], triage["failed"]) == (3, 1, 1)
    assert round(triage["cost_usd"], 9) == 0.6
    assert (triage["owner"], triage["risk"], triage["published_version"]) == (
        "cards",
        "high",
        "1.2.0",
    )
    assert triage["last_eval_score"] == 0.9 and triage["last_run_at"]

    older = api.http.get(
        "/v1/fleet?since=2000-01-01T00:00:00Z&until=2999-01-01T00:00:00Z", headers=api.auth()
    ).json()
    assert older["agents"][1]["runs"] == 4
    service = api.auth(roles=("service",))
    assert api.http.get("/v1/fleet", headers=service).status_code == 403
    world.docket_answer = (503, {"error": "unavailable"})
    assert api.http.get("/v1/fleet", headers=api.auth()).status_code == 503


def test_run_list_filters_and_pages(api: Api, world: World, db: psycopg.Connection[Any]) -> None:
    ids = []
    for day in (1, 2, 3):
        world.version = f"1.0.{day}"
        ids.append(api.invoke().json()["run_id"])
        db.execute(
            "UPDATE run SET created_at = %s WHERE run_id = %s", (f"2026-01-0{day}Z", ids[-1])
        )

    def page(query: str) -> list[str]:
        response = api.http.get(f"/v1/runs?{query}", headers=api.auth())
        assert response.status_code == 200, response.text
        return [run["run_id"] for run in response.json()]

    assert page("version=1.0.2") == [ids[1]]
    assert page("created_from=2026-01-02T00:00:00Z&created_to=2026-01-03T00:00:00Z") == [ids[1]]
    assert page("limit=2") == [ids[2], ids[1]]
    assert page(f"limit=2&before={ids[1]}") == [ids[0]]
    # runs created at the same moment are paged without loss
    db.execute("UPDATE run SET created_at = '2026-01-05Z'")
    first = page("limit=2")
    assert sorted(first + page(f"limit=2&before={first[-1]}")) == sorted(ids)
    foreign = api.auth(tenant="other")
    assert api.http.get(f"/v1/runs?before={ids[0]}", headers=foreign).status_code == 404
