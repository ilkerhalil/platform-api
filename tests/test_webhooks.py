"""API-08: real GitHub and Jira bodies, a real worker."""

import hashlib
import hmac
import json
import logging
from collections.abc import Callable
from pathlib import Path
from typing import Any

import httpx
import psycopg
import pytest
import yaml

from platform_api.api.webhooks import RedactSecretPath
from platform_api.config import Settings
from tests.conftest import Api, Workers, until
from tests.fakes import World

SECRET = "synthetic-webhook-secret"

ROUTES = {
    "agent_accounts": ["platform-agent[bot]", "jira-agent-id"],
    "routes": [
        {"source": "github", "match": "acme/payments", "tenant": "acme", "agent": "triage"},
        {"source": "github", "match": "acme/legacy", "system": "agentteam"},
        {"source": "jira", "match": "CARD", "tenant": "acme", "agent": "claims"},
    ],
}


def github_body(
    action: str = "opened",
    repo: str = "acme/payments",
    sender: str = "octocat",
    **extra: Any,
) -> dict[str, Any]:
    """Trimmed from GitHub's documented `issues` payload; unknown fields must not matter."""
    user = {"login": sender, "id": 1, "node_id": "MDQ6VXNlcjE=", "type": "User"}
    return {
        "action": action,
        "issue": {
            "url": f"https://api.github.com/repos/{repo}/issues/1347",
            "id": 1,
            "number": 1347,
            "title": "Statement shows the wrong date",
            "user": user,
            "labels": [{"id": 208045946, "name": "bug"}],
            "state": "open",
            "body": "Synthetic report.",
            "html_url": f"https://github.com/{repo}/issues/1347",
        },
        "repository": {"id": 1296269, "full_name": repo, "private": True},
        "sender": user,
        **extra,
    }


@pytest.fixture
def config(make_settings: Callable[..., Settings], tmp_path: Path) -> Settings:
    routes = tmp_path / "routes.yaml"
    routes.write_text(yaml.safe_dump(ROUTES), encoding="utf-8")
    return make_settings(
        github_webhook_secret=SECRET, jira_webhook_secret=SECRET, webhook_routes=routes
    )


@pytest.fixture
def hooks(start_api: Callable[[Settings], Api], config: Settings, workers: Workers) -> Api:
    workers.config = config
    workers.start()
    return start_api(config)


def sign(body: bytes) -> str:
    return "sha256=" + hmac.new(SECRET.encode(), body, hashlib.sha256).hexdigest()


def github(api: Api, payload: dict[str, Any], event: str = "issues", **headers: str) -> Any:
    body = json.dumps(payload).encode()
    return api.http.post(
        "/v1/webhooks/github",
        content=body,
        headers={
            "Content-Type": "application/json",
            "X-GitHub-Event": event,
            "X-GitHub-Delivery": "72d3162e-cc78-11e3-81ab-4c9367dc0958",
            "X-Hub-Signature-256": sign(body),
            **headers,
        },
    )


def outcome(db: psycopg.Connection[Any], response: httpx.Response) -> tuple[str, str | None]:
    assert response.status_code == 202, response.text
    event_id = response.json()["event_id"]
    row = until(
        lambda: db.execute(
            "SELECT outcome, run_id FROM webhook_event WHERE event_id = %s "
            "AND outcome <> 'received'",
            (event_id,),
        ).fetchone()
    )
    return row[0], row[1]


def run_count(db: psycopg.Connection[Any]) -> int:
    return int(db.execute("SELECT count(*) FROM run").fetchone()[0])  # type: ignore[index]


def test_a_github_issue_starts_one_run(
    hooks: Api, world: World, db: psycopg.Connection[Any]
) -> None:
    first = github(hooks, github_body())
    result, run_id = outcome(db, first)
    assert result == "run" and run_id
    run = hooks.run(run_id)
    assert (run["agent"], run["trigger"], run["subject_type"]) == ("triage", "webhook", "system")
    until(lambda: run_id in world.requests)
    row = db.execute("SELECT input, tainted FROM run").fetchone()
    assert row is not None
    assert row[0] == {
        "source": "github",
        "event": "issues",
        "action": "opened",
        "repo": "acme/payments",
        "number": 1347,
        "title": "Statement shows the wrong date",
        "body": "Synthetic report.",
        "url": "https://github.com/acme/payments/issues/1347",
    }
    assert row[1] is True  # the text came from outside
    # redelivered, or replayed under another delivery id: still one run
    for headers in ({}, {"X-GitHub-Delivery": "other"}):
        again = github(hooks, github_body(), **headers)
        assert again.status_code == 202 and again.json()["duplicate"] is True
    assert run_count(db) == 1


def test_comments_and_pull_requests(hooks: Api, db: psycopg.Connection[Any]) -> None:
    comment = {"user": {"login": "octocat", "type": "User"}, "body": "please look"}
    payload = github_body(action="created", comment=comment)
    assert outcome(db, github(hooks, payload, "issue_comment"))[0] == "run"
    pull = github_body()
    pull["pull_request"] = pull.pop("issue")
    assert outcome(db, github(hooks, pull, "pull_request"))[0] == "run"
    closed = github(hooks, github_body(action="closed"))
    assert outcome(db, closed)[0] == "ignored"
    assert outcome(db, github(hooks, {"zen": "x"}, "ping"))[0] == "ignored"
    assert run_count(db) == 2


@pytest.mark.parametrize(
    "comment",
    [
        {"user": {"login": "Platform-Agent[bot]", "type": "Bot"}, "body": "done"},
        {"user": {"login": "another-app[bot]", "type": "Bot"}, "body": "done"},
    ],
)
def test_the_agents_own_comment_starts_nothing(
    hooks: Api, db: psycopg.Connection[Any], comment: dict[str, Any]
) -> None:
    payload = github_body(action="created", comment=comment, sender=comment["user"]["login"])
    assert outcome(db, github(hooks, payload, "issue_comment"))[0] == "own_event"
    assert run_count(db) == 0


def test_routing(hooks: Api, db: psycopg.Connection[Any]) -> None:
    other = github(hooks, github_body(repo="acme/legacy"))
    assert outcome(db, other) == ("for_agentteam", None)
    assert outcome(db, github(hooks, github_body(repo="acme/unknown"))) == ("no_route", None)
    assert run_count(db) == 0


def test_a_refused_run_is_recorded_not_retried(
    hooks: Api, world: World, db: psycopg.Connection[Any]
) -> None:
    world.frozen.add("triage")
    assert outcome(db, github(hooks, github_body())) == ("refused_agent_frozen", None)


def test_unsigned_or_wrongly_signed_events_are_refused(
    hooks: Api, db: psycopg.Connection[Any]
) -> None:
    for signature in ("", "sha256=" + "0" * 64):
        response = github(hooks, github_body(), **{"X-Hub-Signature-256": signature})
        assert response.status_code == 401
    assert hooks.http.post("/v1/webhooks/jira", json={}).status_code == 401
    assert hooks.http.post("/v1/webhooks/gitlab", json={}).status_code == 422
    assert db.execute("SELECT count(*) FROM webhook_event").fetchone() == (0,)


def test_a_source_without_secret_is_closed(api: Api) -> None:
    assert api.http.post("/v1/webhooks/github", content=b"{}").status_code == 503


JIRA = {
    "timestamp": 1766000000000,
    "webhookEvent": "jira:issue_created",
    "user": {"accountId": "person-1", "accountType": "atlassian"},
    "issue": {
        "id": "10002",
        "key": "CARD-7",
        "fields": {
            "summary": "Limit question",
            "description": "Synthetic.",
            "project": {"key": "CARD"},
        },
    },
}


def test_jira_with_a_signature(hooks: Api, db: psycopg.Connection[Any]) -> None:
    body = json.dumps(JIRA).encode()
    response = hooks.http.post(
        "/v1/webhooks/jira", content=body, headers={"X-Hub-Signature": sign(body)}
    )
    result, run_id = outcome(db, response)
    assert result == "run" and hooks.run(str(run_id))["agent"] == "claims"
    assert hooks.http.post(f"/v1/webhooks/jira/{SECRET}", content=body).status_code == 404


def test_jira_with_a_secret_address(
    start_api: Callable[[Settings], Api],
    config: Settings,
    workers: Workers,
    db: psycopg.Connection[Any],
) -> None:
    config.jira_webhook_mode = "secret_path"
    workers.config = config
    workers.start()
    api = start_api(config)
    assert api.http.post("/v1/webhooks/jira/guess", json=JIRA).status_code == 404
    assert api.http.post("/v1/webhooks/jira", json=JIRA).status_code == 404
    own = {**JIRA, "user": {"accountId": "jira-agent-id"}}
    assert outcome(db, api.http.post(f"/v1/webhooks/jira/{SECRET}", json=own))[0] == "own_event"
    response = api.http.post(f"/v1/webhooks/jira/{SECRET}", json=JIRA)
    assert outcome(db, response)[0] == "run"


def test_the_secret_address_is_not_logged() -> None:
    record = logging.LogRecord(
        "uvicorn.access",
        logging.INFO,
        "",
        0,
        '%s - "%s %s HTTP/%s" %d',
        ("10.0.0.1", "POST", f"/v1/webhooks/jira/{SECRET}", "1.1", 202),
        None,
    )
    RedactSecretPath().filter(record)
    assert SECRET not in record.getMessage() and "/v1/webhooks/jira/***" in record.getMessage()


def test_a_webhook_whose_input_does_not_fit_is_recorded(
    hooks: Api, world: World, db: psycopg.Connection[Any]
) -> None:
    world.manifest["input_schema"] = {"type": "object", "required": ["not_in_the_event"]}

    assert outcome(db, github(hooks, github_body())) == ("refused_invalid_input", None)
    assert run_count(db) == 0
