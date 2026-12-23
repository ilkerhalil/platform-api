"""RTM-06, the platform side: checkpoints of a run, encrypted and gone when it ends."""

import base64
from typing import Any

import psycopg

from tests.conftest import Api, Workers, box_auth, until
from tests.fakes import World

SECRET = b"synthetic customer text"


def b64(data: bytes) -> str:
    return base64.b64encode(data).decode()


def blob(data: bytes, type_: str = "msgpack") -> dict[str, str]:
    return {"type": type_, "data": b64(data)}


def put(
    api: Api,
    world: World,
    run_id: str,
    checkpoint_id: str,
    data: bytes,
    parent: str | None = None,
    ns: str = "",
) -> int:
    return api.http.put(
        f"/v1/runs/{run_id}/checkpoints/{checkpoint_id}",
        params={"ns": ns},
        json={"parent_id": parent, "checkpoint": blob(data), "metadata": blob(b"{}", "json")},
        headers=box_auth(world, run_id),
    ).status_code


def get(api: Api, world: World, run_id: str, **params: str) -> Any:
    return api.http.get(
        f"/v1/runs/{run_id}/checkpoints", params=params, headers=box_auth(world, run_id)
    )


def write(
    api: Api, world: World, run_id: str, idx: int, data: bytes, checkpoint_id: str = "c2"
) -> int:
    return api.http.put(
        f"/v1/runs/{run_id}/checkpoints/{checkpoint_id}/writes/task-1",
        json={
            "task_path": "~p",
            "writes": [{"idx": idx, "channel": "messages", **blob(data)}],
        },
        headers=box_auth(world, run_id),
    ).status_code


def started(api: Api, world: World) -> str:
    run_id = str(api.invoke().json()["run_id"])
    until(lambda: run_id in world.requests and api.run(run_id)["status"] == "running")
    return run_id


def test_checkpoints_survive_a_pause_and_end_with_the_run(
    api: Api, world: World, workers: Workers, db: psycopg.Connection[Any]
) -> None:
    workers.start()
    run_id = started(api, world)
    assert get(api, world, run_id).status_code == 404
    assert put(api, world, run_id, "c1", b"first") == 204
    assert put(api, world, run_id, "c2", SECRET, parent="c1") == 204
    assert put(api, world, run_id, "other", b"sub graph", ns="child") == 204
    assert write(api, world, run_id, 0, b"w0") == 204
    assert write(api, world, run_id, 0, b"ignored") == 204
    assert write(api, world, run_id, -1, b"error 1") == 204
    assert write(api, world, run_id, -1, b"error 2") == 204

    newest = get(api, world, run_id).json()
    assert newest == {
        "checkpoint_id": "c2",
        "parent_id": "c1",
        "checkpoint": blob(SECRET),
        "metadata": blob(b"{}", "json"),
        "writes": [
            {"task_id": "task-1", "task_path": "~p", "idx": i, "channel": "messages", **blob(d)}
            for i, d in ((-1, b"error 2"), (0, b"w0"))
        ],
    }
    assert get(api, world, run_id, checkpoint_id="c1").json()["checkpoint"] == blob(b"first")
    assert get(api, world, run_id, ns="child").json()["checkpoint_id"] == "other"
    assert get(api, world, run_id, checkpoint_id="nope").status_code == 404
    stored = db.execute("SELECT data FROM checkpoint").fetchall()
    assert all(SECRET not in bytes(row[0]) for row in stored)

    # the next box of the run reads them
    old = box_auth(world, run_id)
    note = {"tool": "note.add", "arguments": {"text": "x"}, "tool_call_id": "c"}
    suspended = api.http.post(
        f"/v1/runs/{run_id}:suspend", json={"approvals": [note]}, headers=old
    ).json()
    assert get(api, world, run_id).status_code == 401
    api.http.post(
        f"/v1/approvals/{suspended['approvals'][0]['approval_id']}:decide",
        json={"decision": "approve"},
        headers=api.auth(sub="bora", roles=("approver",)),
    )
    until(lambda: world.requests[run_id]["attempt"] == 2)
    assert get(api, world, run_id).json()["checkpoint_id"] == "c2"
    assert api.http.get(f"/v1/runs/{run_id}/checkpoints", headers=old).status_code == 401

    api.http.post(f"/v1/runs/{run_id}:cancel", headers=api.auth())
    assert db.execute("SELECT count(*) FROM checkpoint").fetchone() == (0,)
    assert db.execute("SELECT count(*) FROM checkpoint_write").fetchone() == (0,)
    # the approval and its encrypted arguments stay for the audit
    assert db.execute("SELECT count(*) FROM approval").fetchone() == (1,)


def test_too_large_or_not_base64(api: Api, world: World, workers: Workers) -> None:
    workers.start()
    run_id = started(api, world)
    assert put(api, world, run_id, "big", b"x" * (4 * 1024 * 1024)) == 413
    assert write(api, world, run_id, 0, b"x" * (4 * 1024 * 1024 + 1)) == 413
    assert put(api, world, run_id, "fits", b"x" * (4 * 1024 * 1024 - 2)) == 204
    response = api.http.put(
        f"/v1/runs/{run_id}/checkpoints/bad",
        json={"checkpoint": {"type": "t", "data": "%%%"}, "metadata": blob(b"")},
        headers=box_auth(world, run_id),
    )
    assert response.status_code == 422
    assert get(api, world, run_id, checkpoint_id="big").status_code == 404
