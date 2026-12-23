"""API-11: feedback, its sources, the list CAT-08 reads and the Langfuse score."""

import base64
import subprocess
from collections.abc import Callable
from typing import Any

import httpx

from platform_api.config import Settings
from tests.conftest import Api, Workers, until
from tests.fakes import World

EXPERT = {"sub": "eda", "roles": ("expert",)}
JUDGE = {"sub": "judge", "roles": ("service",), "client_id": "eval-judge"}


def post(api: Api, run_id: str, who: dict[str, Any] | None = None, **body: Any) -> httpx.Response:
    body = {"label": "wrong", "source": "user", **body}
    return api.http.post(f"/v1/runs/{run_id}/feedback", json=body, headers=api.auth(**(who or {})))


def listed(api: Api, query: str = "", **who: Any) -> list[dict[str, Any]]:
    response = api.http.get(f"/v1/feedback{query}", headers=api.auth(**who))
    assert response.status_code == 200, response.text
    rows: list[dict[str, Any]] = response.json()
    return rows


def test_a_wrong_run_reaches_the_list(api: Api) -> None:
    run_id = api.invoke().json()["run_id"]
    other = api.invoke(agent="other").json()["run_id"]
    response = post(api, run_id, reason="outdated rule", error_type="wrong_source")
    assert response.status_code == 201, response.text
    post(api, other, label="correct")
    [row] = listed(api, "?label=wrong")
    assert row == response.json()
    assert (row["run_id"], row["agent"], row["version"]) == (run_id, "triage", "1.2.0")
    assert (row["error_type"], row["reason"], row["source"]) == (
        "wrong_source",
        "outdated rule",
        "user",
    )
    assert [r["run_id"] for r in listed(api, "?agent=other")] == [other]
    assert listed(api, "?since=2999-01-01T00:00:00Z") == []
    assert listed(api, tenant="other") == []
    assert post(api, run_id, who={"tenant": "other"}).status_code == 404

    # the same person changes their mind: still one opinion
    post(api, run_id, label="correct")
    assert [r["label"] for r in listed(api, "?agent=triage")] == ["correct"]


def test_sources_are_kept_apart(api: Api) -> None:
    run_id = api.invoke().json()["run_id"]
    for source in ("expert", "rule", "judge"):
        assert post(api, run_id, source=source).status_code == 403
    assert post(api, run_id, EXPERT, source="expert").status_code == 201
    assert post(api, run_id, EXPERT, source="judge").status_code == 403
    assert post(api, run_id, JUDGE, source="judge").status_code == 201
    assert post(api, run_id, JUDGE, source="rule").status_code == 201
    for source in ("user", "expert"):
        assert post(api, run_id, JUDGE, source=source).status_code == 403
    assert post(api, run_id, source="user", error_type="boring").status_code == 422
    assert [r["source"] for r in listed(api, "?source=judge")] == ["judge"]
    assert listed(api, "?source=user") == []


def test_score_reaches_langfuse_in_the_background(
    start_api: Callable[[Settings], Api],
    make_settings: Callable[..., Settings],
    fakes: tuple[World, str],
    world: World,
    workers: Workers,
) -> None:
    config = make_settings(
        langfuse_url=fakes[1], langfuse_public_key="pk-test", langfuse_secret_key="sk-test"
    )
    api = start_api(config)
    workers.config = config
    worker: subprocess.Popen[bytes] = workers.start()
    world.score_status = 500
    world.score_delay = 3
    run = api.invoke().json()
    response = post(api, run["run_id"], reason="private words", error_type="unsafe")
    assert response.status_code == 201 and response.elapsed.total_seconds() < 2
    until(lambda: world.scores)  # Langfuse refuses, the job comes back
    world.score_status, world.score_delay = 200, 0
    until(lambda: len(world.scores) >= 2, timeout=30)
    score = world.scores[-1]
    assert score["traceId"] == run["trace_id"]
    assert (score["name"], score["value"]) == ("feedback_user", "wrong")
    assert score["id"] == response.json()["feedback_id"]
    assert score["auth"] == "Basic " + base64.b64encode(b"pk-test:sk-test").decode()
    assert "private words" not in str(world.scores)
    assert worker.poll() is None


def test_unreachable_langfuse_does_not_fail_feedback(
    start_api: Callable[[Settings], Api], make_settings: Callable[..., Settings]
) -> None:
    api = start_api(make_settings(langfuse_url="http://127.0.0.1:1"))
    run_id = api.invoke().json()["run_id"]
    assert post(api, run_id).status_code == 201
