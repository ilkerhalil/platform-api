"""GitHub and Jira events: their signature, the routing table and what a run gets from them."""

import hashlib
import hmac
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal

import yaml
from pydantic import BaseModel, ConfigDict, Field, model_validator

Source = Literal["github", "jira"]

# What starts work when a route says nothing else.
DEFAULT_EVENTS: dict[str, list[str]] = {
    "github": [
        "issues.opened",
        "issue_comment.created",
        "pull_request.opened",
        "pull_request.reopened",
    ],
    "jira": ["jira:issue_created", "comment_created"],
}
_TEXT_CHARS = 20_000


def signature_ok(secret: str, body: bytes, header: str | None) -> bool:
    expected = "sha256=" + hmac.new(secret.encode(), body, hashlib.sha256).hexdigest()
    return header is not None and hmac.compare_digest(expected.encode(), header.encode())


class Route(BaseModel):
    model_config = ConfigDict(extra="forbid")

    source: Source
    match: str  # GitHub repository "owner/name", or Jira project key
    system: str = "platform"  # another name: the event belongs to that system, no run here
    tenant: str | None = None
    agent: str | None = None
    env: Literal["sandbox", "test", "pilot", "prod"] = "pilot"
    pilot_group: str | None = None
    events: list[str] | None = None

    @model_validator(mode="after")
    def _platform_needs_an_agent(self) -> "Route":
        if self.system == "platform" and not (self.tenant and self.agent):
            raise ValueError("a platform route names tenant and agent")
        return self


class Routes(BaseModel):
    model_config = ConfigDict(extra="forbid")

    # Logins (GitHub) and account ids (Jira) the agents write with. Their events start nothing.
    agent_accounts: list[str] = Field(min_length=1)
    routes: list[Route]

    @model_validator(mode="after")
    def _one_system_per_board(self) -> "Routes":
        keys = [(route.source, route.match.lower()) for route in self.routes]
        if len(keys) != len(set(keys)):
            raise ValueError("a repository or board has one route")
        return self

    def find(self, source: str, match: str) -> Route | None:
        wanted = (source, match.lower())
        return next((r for r in self.routes if (r.source, r.match.lower()) == wanted), None)


def load_routes(path: Path) -> Routes:
    return Routes.model_validate(yaml.safe_load(path.read_text(encoding="utf-8")))


@dataclass(frozen=True)
class Event:
    match: str
    name: str  # "issues.opened", "comment_created"
    authors: frozenset[str]
    bot_comment: bool
    input: dict[str, Any]


def _text(value: Any) -> str:
    return str(value or "")[:_TEXT_CHARS]


def _github(event_type: str, body: dict[str, Any]) -> Event | None:
    repo = (body.get("repository") or {}).get("full_name")
    item = body.get("pull_request") or body.get("issue")
    if not repo or not item:
        return None
    comment = body.get("comment") or {}
    users = [body.get("sender") or {}, comment.get("user") or {}]
    input_ = {
        "source": "github",
        "event": event_type,
        "action": body.get("action"),
        "repo": repo,
        "number": item.get("number"),
        "title": _text(item.get("title")),
        "body": _text(item.get("body")),
        "url": item.get("html_url"),
    }
    if comment:
        input_["comment"] = _text(comment.get("body"))
    return Event(
        match=repo,
        name=f"{event_type}.{body.get('action')}",
        authors=frozenset(str(u["login"]).lower() for u in users if u.get("login")),
        bot_comment=bool(comment) and any(u.get("type") == "Bot" for u in users),
        input=input_,
    )


def _jira(body: dict[str, Any]) -> Event | None:
    name, issue = body.get("webhookEvent"), body.get("issue") or {}
    fields = issue.get("fields") or {}
    key = issue.get("key")
    if not name or not key:
        return None
    project = (fields.get("project") or {}).get("key") or str(key).rsplit("-", 1)[0]
    comment = body.get("comment") or {}
    users = [body.get("user") or {}, comment.get("author") or {}]
    input_ = {
        "source": "jira",
        "event": name,
        "issue": key,
        "title": _text(fields.get("summary")),
        "body": _text(fields.get("description")),
    }
    if comment:
        input_["comment"] = _text(comment.get("body"))
    return Event(
        match=project,
        name=name,
        authors=frozenset(
            str(u[field]).lower() for u in users for field in ("accountId", "name") if u.get(field)
        ),
        bot_comment=bool(comment) and any(u.get("accountType") == "app" for u in users),
        input=input_,
    )


def parse(source: str, event_type: str, body: dict[str, Any]) -> Event | None:
    """None when the body is not about an issue or a pull request."""
    return _github(event_type, body) if source == "github" else _jira(body)
