"""API-05: ordered events, SSE resume, two instances."""

import json
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from typing import Any

import platform_contracts
import pytest

from platform_api.config import Settings
from tests.conftest import Api, Workers, box_auth, until
from tests.fakes import World


def step(n: int = 1) -> dict[str, Any]:
    return {"type": "step_finished", "ts": "2030-01-01T00:00:00Z", "data": {"step": n}}


def post(api: Api, world: World, run_id: str, *events: dict[str, Any]) -> Any:
    return api.http.post(
        f"/v1/runs/{run_id}/events", json={"events": list(events)}, headers=box_auth(world, run_id)
    )


def read(api: Api, run_id: str, last: int = 0, stop: int | None = None) -> list[dict[str, Any]]:
    """Read the stream to its end, or drop the connection after `stop` events."""
    headers = {**api.auth(), "Last-Event-ID": str(last)}
    events: list[dict[str, Any]] = []
    with api.http.stream("GET", f"/v1/runs/{run_id}/events", headers=headers) as response:
        assert response.status_code == 200
        event_id = 0
        for line in response.iter_lines():
            if line.startswith("id: "):
                event_id = int(line[4:])
            if line.startswith("data: "):
                event = json.loads(line[6:])
                platform_contracts.validate("run-event", event)
                assert event["seq"] == event_id
                events.append(event)
                if len(events) == stop:
                    break
    return events


def running(api: Api, world: World, workers: Workers) -> str:
    if not workers.processes:
        workers.start()
    run_id: str = api.invoke().json()["run_id"]
    until(lambda: run_id in world.requests)
    return run_id


def test_concurrent_writers_give_no_gaps_or_duplicates(
    api: Api, world: World, workers: Workers
) -> None:
    run_id = running(api, world, workers)
    with ThreadPoolExecutor(8) as pool:
        codes = list(
            pool.map(lambda n: post(api, world, run_id, step(n), step(n)).status_code, range(20))
        )
    assert codes == [200] * 20
    api.http.post(f"/v1/runs/{run_id}:cancel", headers=api.auth())
    seqs = [e["seq"] for e in read(api, run_id)]
    assert seqs == list(range(1, 44))  # queued, running, 40 posted, cancelled


def test_reconnect_with_last_event_id_loses_nothing_across_two_instances(
    start_api: Callable[[Settings], Api], settings: Settings, world: World, workers: Workers
) -> None:
    writer, reader = start_api(settings), start_api(settings)
    run_id = running(writer, world, workers)
    first = read(reader, run_id, stop=2)  # then the connection drops
    post(writer, world, run_id, step(1))  # written while nobody listens

    with ThreadPoolExecutor(1) as pool:
        rest = pool.submit(read, reader, run_id, first[-1]["seq"])
        for n in (2, 3):
            post(writer, world, run_id, step(n))
        approval = {"type": "approval_required", "ts": "2030-01-01T00:00:00Z",
                    "data": {"tool": "core.pay", "summary": "approval needed"}}  # fmt: skip
        assert post(writer, world, run_id, approval).status_code == 200
        writer.http.post(
            f"/v1/runs/{run_id}/result",
            json={"status": "completed"},
            headers=box_auth(world, run_id),
        )
        events = first + rest.result(timeout=20)
    assert [e["seq"] for e in events] == list(range(1, len(events) + 1))
    assert [e["type"] for e in events] == [
        "status", "status", "step_finished", "step_finished", "step_finished",
        "approval_required", "result", "status",
    ]  # fmt: skip


def test_live_events_reach_a_reader_on_the_other_instance_at_once(
    start_api: Callable[[Settings], Api], settings: Settings, world: World, workers: Workers
) -> None:
    writer, reader = start_api(settings), start_api(settings)
    run_id = running(writer, world, workers)
    with ThreadPoolExecutor(1) as pool:
        live = pool.submit(read, reader, run_id, 2, 1)
        post(writer, world, run_id, step())
        # far below the 15 s keepalive, so NOTIFY delivered it
        assert live.result(timeout=5)[0]["type"] == "step_finished"


@pytest.mark.parametrize(
    "event",
    [
        {"type": "message_delta", "data": {"content": "the customer said ..."}},
        {"type": "message_delta", "data": {"text": "hello"}},
        {"type": "step_finished", "data": {"summary": "x" * 201}},
        {"type": "step_finished", "data": {"ref": "free text is not a reference"}},
        {"type": "status", "data": {"status": "completed"}},
        {"type": "result", "data": {}},
    ],
    ids=["content", "text", "long-summary", "bad-ref", "status", "result"],
)
def test_content_and_server_events_are_refused(
    api: Api, world: World, workers: Workers, event: dict[str, Any]
) -> None:
    run_id = running(api, world, workers)
    response = post(api, world, run_id, {**event, "ts": "2030-01-01T00:00:00Z"})
    assert response.status_code == 422, response.text
    assert "customer said" not in response.text
