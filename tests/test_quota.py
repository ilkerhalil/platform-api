"""API-12: per-team slots and daily limit, two priorities, background work not starved."""

from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from typing import Any

from platform_api.config import Settings
from tests.conftest import Api, Workers, box_auth, until
from tests.fakes import World

SERVICE = {"sub": "batch", "roles": ("service",), "client_id": "nightly"}


def setup(
    start_api: Callable[[Settings], Api],
    make_settings: Callable[..., Settings],
    workers: Workers,
    **limits: Any,
) -> Api:
    config = make_settings(**limits)
    workers.config = config
    workers.start()
    return start_api(config)


def submit(api: Api, world: World, team: str, who: dict[str, Any] | None = None) -> str:
    world.manifest["owner"] = team
    response = api.invoke(who=who)
    assert response.status_code == 202, response.text
    return str(response.json()["run_id"])


def finish(api: Api, world: World, run_id: str) -> None:
    response = api.http.post(
        f"/v1/runs/{run_id}/result", json={"status": "completed"}, headers=box_auth(world, run_id)
    )
    assert response.status_code == 204, response.text


def running(world: World, done: set[str]) -> list[str]:
    return [run_id for run_id in world.created if run_id not in done]


def test_one_teams_batch_does_not_delay_another(
    start_api: Callable[[Settings], Api],
    make_settings: Callable[..., Settings],
    workers: Workers,
    world: World,
) -> None:
    api = setup(start_api, make_settings, workers, max_running_per_team=3)
    world.manifest["owner"] = "batch-team"
    with ThreadPoolExecutor(8) as pool:
        codes = list(pool.map(lambda _: api.invoke(who=SERVICE).status_code, range(200)))
    assert codes == [202] * 200
    until(lambda: len(world.created) == 3)

    mine = submit(api, world, "other-team")
    until(lambda: mine in world.requests, timeout=5)
    # still only the three of the batch beside it
    assert len(world.created) == 4

    # a finished run frees exactly one slot
    first = running(world, {mine})[0]
    finish(api, world, first)
    until(lambda: len(world.created) == 5)
    assert len(running(world, {first, mine})) == 3


def test_people_go_first_and_background_keeps_one_slot(
    start_api: Callable[[Settings], Api],
    make_settings: Callable[..., Settings],
    workers: Workers,
    world: World,
) -> None:
    api = setup(start_api, make_settings, workers, team_limits={"cards": {"running": 3}})
    fillers = [submit(api, world, "cards") for _ in range(3)]
    until(lambda: len(world.created) == 3)
    background = [submit(api, world, "cards", SERVICE) for _ in range(3)]
    people = [submit(api, world, "cards") for _ in range(3)]

    # fillers finish one by one; each time one waiting run gets the free slot
    holding, order = list(fillers), []
    while len(order) < 6:
        finish(api, world, holding.pop(0))
        count = 4 + len(order)
        until(lambda n=count: len(world.created) == n)
        order.append(world.created[-1])
        holding.append(order[-1])
    # one slot for background, the rest to people, who overtake the earlier background work
    assert order[:3] == [background[0], people[0], people[1]]
    assert set(order) == set(background + people)
    assert order.index(people[2]) < order.index(background[2])


def test_daily_limit_per_team(
    start_api: Callable[[Settings], Api],
    make_settings: Callable[..., Settings],
    workers: Workers,
    world: World,
    db: Any,
) -> None:
    api = setup(start_api, make_settings, workers, team_limits={"cards": {"daily": 3}})
    world.manifest["owner"] = "cards"
    with ThreadPoolExecutor(8) as pool:
        codes = list(pool.map(lambda _: api.invoke().status_code, range(8)))
    assert sorted(codes) == [202] * 3 + [429] * 5
    refused = api.invoke()
    assert refused.json()["error"]["code"] == "team_daily_limit"
    submit(api, world, "other-team")

    db.execute("UPDATE run SET created_at = created_at - interval '1 day'")
    world.manifest["owner"] = "cards"
    first = api.invoke(key="same")
    assert first.status_code == 202
    for _ in range(2):
        api.invoke()
    # a repeated request is not a new run
    assert api.invoke(key="same").json()["run_id"] == first.json()["run_id"]


def test_a_resumed_run_waits_for_a_slot(
    start_api: Callable[[Settings], Api],
    make_settings: Callable[..., Settings],
    workers: Workers,
    world: World,
) -> None:
    api = setup(start_api, make_settings, workers, max_running_per_team=2)
    paused = submit(api, world, "cards")
    until(lambda: paused in world.requests)
    note = {"tool": "note.add", "arguments": {"text": "x"}, "tool_call_id": "c"}
    approval = api.http.post(
        f"/v1/runs/{paused}:suspend", json={"approvals": [note]}, headers=box_auth(world, paused)
    ).json()["approvals"][0]
    # the paused run holds no slot
    others = [submit(api, world, "cards") for _ in range(2)]
    until(lambda: all(run_id in world.requests for run_id in others))
    api.http.post(
        f"/v1/approvals/{approval['approval_id']}:decide",
        json={"decision": "approve"},
        headers=api.auth(sub="bora", roles=("approver",)),
    )
    until(lambda: api.run(paused)["status"] == "waiting_approval", timeout=2)
    assert world.requests[paused]["attempt"] == 1
    finish(api, world, others[0])
    until(lambda: world.requests[paused]["attempt"] == 2)
