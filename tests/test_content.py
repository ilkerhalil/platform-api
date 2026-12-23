"""GET /v1/runs/{run_id}/content, read through the content store as the person."""

from collections.abc import Callable
from typing import Any

from platform_api.config import Settings
from tests.conftest import Api
from tests.fakes import World

READER = {"sub": "rana", "roles": ("content_reader",)}
STEPS: dict[str, tuple[str, dict[str, list[Any]]]] = {
    "m1": (
        "fake-model",
        {
            "input": [
                {"role": "system", "content": "be brief"},
                {"role": "user", "content": "what is my limit?"},
            ],
            "output": [{"role": "assistant", "content": ""}],
        },
    ),
    "t1": ("kb.search", {"arguments": [{"query": "limit"}], "result": [{"results": ["rule 4"]}]}),
    "m2": (
        "fake-model",
        {"input": [], "output": [{"content": [{"type": "text", "text": "It is 10."}]}]},
    ),
}


def test_question_sources_and_answer(
    start_api: Callable[[Settings], Api],
    make_settings: Callable[..., Settings],
    fakes: tuple[World, str],
    world: World,
) -> None:
    api = start_api(make_settings(content_store_url=fakes[1]))
    path = "/v1/runs/run_1/content"
    reader = api.auth(**READER)
    assert api.http.get(path, headers=reader).json()["error"]["code"] == "content_not_found"
    world.steps = STEPS
    world.reads.clear()
    response = api.http.get(path, headers={**reader, "X-Read-Reason": "complaint 12"})
    assert response.json() == {
        "question": "what is my limit?",
        "sources": [{"title": "kb.search", "text": '{"results": ["rule 4"]}'}],
        "answer": "It is 10.",
    }
    # only what is shown is read, each read as this person and with the reason
    assert [r["path"] for r in world.reads] == [
        "run_1",
        "run_1/m1/input",
        "run_1/t1/result",
        "run_1/m2/output",
    ]
    assert {r["token"] for r in world.reads} == {reader["Authorization"]}
    assert {r["reason"] for r in world.reads} == {"complaint 12"}

    denied = api.http.get(path, headers=api.auth())
    assert (denied.status_code, denied.json()["error"]["code"]) == (403, "forbidden")
    service = api.auth(roles=("service", "content_reader"))
    assert api.http.get(path, headers=service).status_code == 403
    world.content_status = 401
    assert api.http.get(path, headers=reader).status_code == 503


def test_store_down_or_not_set(
    start_api: Callable[[Settings], Api], make_settings: Callable[..., Settings]
) -> None:
    for url in (None, "http://127.0.0.1:1"):
        api = start_api(make_settings(content_store_url=url))
        response = api.http.get("/v1/runs/run_1/content", headers=api.auth(**READER))
        assert response.status_code == 503
        assert response.json()["error"]["code"] == "content_store_unavailable"
