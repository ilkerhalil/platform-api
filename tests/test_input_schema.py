"""API-02: the agent's manifest may hold an input schema and lower limits."""

from typing import Any

import psycopg
import pytest

from tests.conftest import Api, Workers, until
from tests.fakes import World

SCHEMA = {
    "type": "object",
    "required": ["ticket"],
    "additionalProperties": False,
    "properties": {
        "ticket": {"type": "string", "pattern": "^T-[0-9]+$"},
        "lines": {"type": "array", "items": {"$ref": "#/$defs/line"}},
        "extra": {"type": "object", "additionalProperties": {"type": "string"}},
    },
    "$defs": {"line": {"type": "object", "properties": {"amount": {"type": "number"}}}},
}
SECRET = "synthetic-value-7731"


def count(db: psycopg.Connection[Any], table: str) -> int:
    return int(db.execute(f"SELECT count(*) FROM {table}").fetchone()[0])  # type: ignore[index]


@pytest.mark.parametrize(
    ("input_", "field"),
    [
        ({"ticket": SECRET}, "ticket"),
        ({"lines": []}, "ticket"),
        ({"ticket": "T-1", "lines": [{"amount": SECRET}]}, "lines.0.amount"),
        # A key the schema does not declare is part of what was sent.
        ({"ticket": "T-1", SECRET: 1}, None),
        ({"ticket": "T-1", "extra": {SECRET: 5}}, "extra.*"),
    ],
)
def test_a_bad_input_is_422_before_anything_is_queued(
    api: Api, world: World, db: Any, input_: dict[str, Any], field: str | None
) -> None:
    world.manifest["input_schema"] = SCHEMA

    response = api.invoke(input_=input_)

    assert response.status_code == 422, response.text
    error = response.json()["error"]
    assert (error["code"], error["status"]) == ("invalid_input", 422)
    assert (f"field '{field}'" if field else ": the input (") in error["message"]
    assert SECRET not in response.text
    for table in ("run", "idempotency_key", "subject", "procrastinate_jobs"):
        assert count(db, table) == 0, table


def test_a_fitting_input_is_accepted(api: Api, world: World) -> None:
    world.manifest["input_schema"] = SCHEMA
    assert api.invoke(input_={"ticket": "T-1"}).status_code == 202


def test_without_a_schema_any_object_is_accepted(api: Api, world: World) -> None:
    assert api.invoke(input_={"anything": SECRET}).status_code == 202


@pytest.mark.parametrize(
    "schema",
    [
        "object",
        {"type": "strin"},
        {"$ref": "#/$defs/missing"},
        # Nothing is fetched: were it, this address would answer and the input would pass.
        {"$ref": "{fakes}/idp/jwks.json"},
    ],
)
def test_a_schema_that_cannot_be_used_accepts_nothing(
    api: Api, world: World, fakes: tuple[World, str], db: Any, schema: Any
) -> None:
    if isinstance(schema, dict) and str(schema.get("$ref", "")).startswith("{fakes}"):
        schema = {"$ref": schema["$ref"].replace("{fakes}", fakes[1])}
    world.manifest["input_schema"] = schema

    response = api.invoke()

    assert response.status_code == 409, response.text
    assert response.json()["error"]["code"] == "input_schema_unusable"
    assert count(db, "run") == 0


@pytest.mark.parametrize(
    ("limits", "seconds", "steps"),
    [
        ({"max_seconds": 60, "max_steps": 3}, 60, 3),
        ({"max_seconds": 86400, "max_steps": 200}, 900, 50),
        ({"max_steps": 7}, 900, 7),
        (None, 900, 50),
    ],
)
def test_the_manifest_can_only_lower_the_limits(
    api: Api, world: World, db: Any, limits: Any, seconds: int, steps: int
) -> None:
    if limits:
        world.manifest["limits"] = limits
    assert api.invoke().status_code == 202
    assert db.execute("SELECT max_seconds, max_steps FROM run").fetchone() == (seconds, steps)


@pytest.mark.parametrize("limits", [{"max_seconds": 0}, {"max_steps": "5"}, 60])
def test_unreadable_limits_accept_nothing(api: Api, world: World, db: Any, limits: Any) -> None:
    world.manifest["limits"] = limits
    response = api.invoke()
    assert response.status_code == 409, response.text
    assert response.json()["error"]["code"] == "invalid_limits"
    assert count(db, "run") == 0


def test_the_box_gets_the_lowered_limits(api: Api, world: World, workers: Workers, db: Any) -> None:
    world.manifest["limits"] = {"max_seconds": 60, "max_steps": 3}
    workers.start()
    run_id = api.invoke().json()["run_id"]
    until(lambda: run_id in world.requests)
    limits = world.requests[run_id]["limits"]
    assert (limits["max_seconds"], limits["max_steps"]) == (60, 3)
