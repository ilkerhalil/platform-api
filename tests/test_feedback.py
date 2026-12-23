"""API-11: feedback, its sources and the list CAT-08 reads."""

from typing import Any

import httpx

from tests.conftest import Api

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
