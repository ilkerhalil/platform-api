"""API-03: a real worker process against PostgreSQL."""

import os
import signal
import subprocess
from typing import Any

import platform_contracts
import psycopg

from platform_api.config import Settings
from tests.conftest import Api, Workers, box_auth, until
from tests.fakes import World


def status(api: Api, run_id: str) -> str:
    return str(api.run(run_id)["status"])


def complete(api: Api, world: World, run_id: str) -> None:
    response = api.http.post(
        f"/v1/runs/{run_id}/result", json={"status": "completed"}, headers=box_auth(world, run_id)
    )
    assert response.status_code == 204, response.text


def test_worker_starts_a_contract_box(
    api: Api, world: World, worker: subprocess.Popen[bytes]
) -> None:
    run = api.invoke().json()
    until(lambda: run["run_id"] in world.requests)
    box = world.requests[run["run_id"]]
    platform_contracts.validate("box-request", box)
    assert box["traceparent"].split("-")[1] == run["trace_id"]
    assert box["limits"] == {"max_seconds": 900, "max_steps": 50, "budget_usd": 0.5}
    assert status(api, run["run_id"]) == "running"


def test_killed_worker_neither_loses_nor_restarts_the_run(
    api: Api, world: World, workers: Workers, db: psycopg.Connection[Any]
) -> None:
    first = workers.start()
    run_id = api.invoke().json()["run_id"]
    until(lambda: run_id in world.boxes)
    os.kill(first.pid, signal.SIGKILL)
    first.wait()
    assert status(api, run_id) == "running"

    workers.start()
    # the second worker takes the job over (attempts grows) and watches the same box
    until(
        lambda: db.execute(
            "SELECT 1 FROM procrastinate_jobs WHERE attempts >= 1 AND status = 'doing'"
        ).fetchone(),
        timeout=30,
    )
    assert world.created == [run_id]
    complete(api, world, run_id)
    until(
        lambda: db.execute("SELECT 1 FROM procrastinate_jobs WHERE status = 'succeeded'").fetchone()
    )
    assert status(api, run_id) == "completed"
    assert world.created == [run_id]


def test_killed_before_the_box_started_it_starts_once(
    api: Api, world: World, workers: Workers, db: psycopg.Connection[Any]
) -> None:
    world.create_status = 503
    first = workers.start()
    run_id = api.invoke().json()["run_id"]
    until(lambda: status(api, run_id) == "running")
    os.kill(first.pid, signal.SIGKILL)
    first.wait()
    assert world.created == []

    world.create_status = 201
    workers.start()
    until(lambda: world.created == [run_id], timeout=30)
    complete(api, world, run_id)
    assert world.created == [run_id]


def test_stopped_worker_hands_the_job_over(
    api: Api, world: World, workers: Workers, db: psycopg.Connection[Any]
) -> None:
    first = workers.start()
    run_id = api.invoke().json()["run_id"]
    until(lambda: run_id in world.boxes)
    first.terminate()
    first.wait(timeout=30)
    workers.start()
    complete(api, world, run_id)
    until(
        lambda: db.execute(
            "SELECT 1 FROM procrastinate_jobs WHERE status = 'succeeded'"
        ).fetchone(),
        timeout=30,
    )
    assert world.created == [run_id]


def test_failed_box_fails_the_run(api: Api, world: World, worker: subprocess.Popen[bytes]) -> None:
    run_id = api.invoke().json()["run_id"]
    until(lambda: run_id in world.boxes)
    world.boxes[run_id] = {"run_id": run_id, "phase": "failed", "reason": "out_of_memory"}
    until(lambda: status(api, run_id) == "failed")
    assert api.run(run_id)["error"] == {"code": "box_failed", "message": "out_of_memory"}
    until(lambda: run_id in world.deleted)


def test_rejected_box_fails_the_run_without_retrying(
    api: Api, world: World, worker: subprocess.Popen[bytes]
) -> None:
    world.create_status = 422
    run_id = api.invoke().json()["run_id"]
    until(lambda: status(api, run_id) == "failed")
    assert api.run(run_id)["error"]["code"] == "box_rejected"


def test_lost_heartbeat_fails_the_run(
    api: Api, world: World, settings: Settings, workers: Workers
) -> None:
    workers.config = settings.model_copy(update={"heartbeat_timeout_seconds": 2.0})
    workers.start()
    run_id = api.invoke().json()["run_id"]
    until(lambda: run_id in world.boxes)
    del world.boxes[run_id]  # the box vanishes without a result
    until(lambda: status(api, run_id) == "failed")
    assert api.run(run_id)["error"]["code"] == "heartbeat_lost"
    assert world.created == [run_id]  # a started run is never started again


def test_worker_outage_longer_than_the_heartbeat_keeps_a_live_run(
    api: Api, world: World, settings: Settings, workers: Workers, db: psycopg.Connection[Any]
) -> None:
    workers.config = settings.model_copy(update={"heartbeat_timeout_seconds": 2.0})
    first = workers.start()
    run_id = api.invoke().json()["run_id"]
    until(lambda: run_id in world.boxes)
    os.kill(first.pid, signal.SIGKILL)
    first.wait()
    db.execute("UPDATE run SET heartbeat_at = now() - interval '1 hour'")

    workers.start()
    until(
        lambda: db.execute(
            "SELECT 1 FROM run WHERE heartbeat_at > now() - interval '1 second'"
        ).fetchone(),
        timeout=30,
    )
    assert status(api, run_id) == "running" and world.created == [run_id]


def test_runs_on_the_same_repository_run_one_at_a_time(
    api: Api, world: World, worker: subprocess.Popen[bytes]
) -> None:
    first = api.invoke(input_={"repo": "acme/app", "n": 1}).json()["run_id"]
    until(lambda: first in world.boxes)
    second = api.invoke(input_={"repo": "acme/app", "n": 2}).json()["run_id"]
    third = api.invoke(input_={"repo": "acme/other"}).json()["run_id"]
    until(lambda: third in world.boxes)
    assert status(api, second) == "queued" and second not in world.boxes
    complete(api, world, first)
    until(lambda: second in world.boxes)
