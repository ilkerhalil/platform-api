from datetime import datetime
from typing import Any

from sqlalchemy import DateTime, ForeignKey, Identity, Index, UniqueConstraint, func
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column


class Base(DeclarativeBase):
    type_annotation_map = {
        datetime: DateTime(timezone=True),
        dict[str, Any]: JSONB,
        list[str]: JSONB,
    }


class Run(Base):
    __tablename__ = "run"
    __table_args__ = (
        Index("run_tenant_created", "tenant", "created_at"),
        Index("run_team_created", "tenant", "team", "created_at"),
    )

    run_id: Mapped[str] = mapped_column(primary_key=True)
    tenant: Mapped[str]
    agent: Mapped[str]
    version: Mapped[str]
    package_digest: Mapped[str]
    env: Mapped[str]
    status: Mapped[str] = mapped_column(default="queued")
    subject_type: Mapped[str]
    subject_hash: Mapped[str]
    trigger: Mapped[str]
    parent_run_id: Mapped[str | None]
    chain: Mapped[list[str]]
    trace_id: Mapped[str]
    pilot_group: Mapped[str | None]
    cost_usd: Mapped[float] = mapped_column(default=0)
    input: Mapped[dict[str, Any]]
    result: Mapped[Any | None] = mapped_column(JSONB(none_as_null=True))
    error: Mapped[dict[str, Any] | None] = mapped_column(JSONB(none_as_null=True))
    # Pinned at accept time.
    max_seconds: Mapped[int]
    max_steps: Mapped[int]
    budget_usd: Mapped[float]
    created_at: Mapped[datetime] = mapped_column(server_default=func.now())
    started_at: Mapped[datetime | None]
    finished_at: Mapped[datetime | None]
    box_created_at: Mapped[datetime | None]
    heartbeat_at: Mapped[datetime | None]
    # A paused run continues in a new box: `attempt` counts boxes, `seconds_used` the time they ran.
    attempt: Mapped[int] = mapped_column(default=1)
    attempt_started_at: Mapped[datetime | None]
    seconds_used: Mapped[float] = mapped_column(default=0)
    tainted: Mapped[bool] = mapped_column(default=False)
    last_seq: Mapped[int] = mapped_column(default=0)
    # Scheduling: see platform_api.dispatch.
    team: Mapped[str] = mapped_column(default="")
    priority: Mapped[int] = mapped_column(default=0)
    ready_at: Mapped[datetime | None]
    slot: Mapped[bool] = mapped_column(default=False)
    # Agent calls agent: see platform_api.children.
    borrowed: Mapped[bool] = mapped_column(default=False)  # a child running on its parent's slot
    caller_name: Mapped[str] = mapped_column(default="")
    peer_budget_usd: Mapped[float] = mapped_column(default=0)
    own_scopes: Mapped[list[str] | None] = mapped_column(JSONB(none_as_null=True))
    scope_ceiling: Mapped[list[str] | None] = mapped_column(JSONB(none_as_null=True))


class RunEvent(Base):
    __tablename__ = "run_event"

    run_id: Mapped[str] = mapped_column(ForeignKey("run.run_id"), primary_key=True)
    seq: Mapped[int] = mapped_column(primary_key=True)
    type: Mapped[str]
    ts: Mapped[datetime]
    data: Mapped[dict[str, Any]]


class IdempotencyKey(Base):
    __tablename__ = "idempotency_key"

    tenant: Mapped[str] = mapped_column(primary_key=True)
    caller: Mapped[str] = mapped_column(primary_key=True)
    key: Mapped[str] = mapped_column(primary_key=True)
    request_hash: Mapped[str]
    run_id: Mapped[str]
    created_at: Mapped[datetime] = mapped_column(server_default=func.now())


class Subject(Base):
    """Pseudonym to real identity. This mapping exists only here."""

    __tablename__ = "subject"

    pseudonym: Mapped[str] = mapped_column(primary_key=True)
    tenant: Mapped[str]
    subject_type: Mapped[str]
    subject_id: Mapped[str]


class Approval(Base):
    __tablename__ = "approval"
    __table_args__ = (
        Index("approval_tenant_status", "tenant", "status", "created_at"),
        Index("approval_run", "run_id"),
    )

    approval_id: Mapped[str] = mapped_column(primary_key=True)
    run_id: Mapped[str] = mapped_column(ForeignKey("run.run_id"))
    attempt: Mapped[int]
    tenant: Mapped[str]
    agent: Mapped[str]
    tool: Mapped[str]
    tool_call_id: Mapped[str]
    args_digest: Mapped[str]
    arguments: Mapped[bytes]  # encrypted
    summary: Mapped[bytes]  # encrypted: it holds argument values
    tainted: Mapped[bool]
    status: Mapped[str] = mapped_column(default="pending")
    requested_by: Mapped[str]
    decided_by: Mapped[str | None]
    reason: Mapped[str | None]
    expires_at: Mapped[datetime]
    used_at: Mapped[datetime | None]
    created_at: Mapped[datetime] = mapped_column(server_default=func.now())


class Checkpoint(Base):
    """Agent state of a run, encrypted; deleted when the run ends."""

    __tablename__ = "checkpoint"

    run_id: Mapped[str] = mapped_column(ForeignKey("run.run_id"), primary_key=True)
    ns: Mapped[str] = mapped_column(primary_key=True)
    checkpoint_id: Mapped[str] = mapped_column(primary_key=True)
    seq: Mapped[int] = mapped_column(Identity())  # insertion order: the newest has the highest
    parent_id: Mapped[str | None]
    type: Mapped[str]
    data: Mapped[bytes]
    metadata_type: Mapped[str]
    metadata_data: Mapped[bytes]


class CheckpointWrite(Base):
    __tablename__ = "checkpoint_write"

    run_id: Mapped[str] = mapped_column(ForeignKey("run.run_id"), primary_key=True)
    ns: Mapped[str] = mapped_column(primary_key=True)
    checkpoint_id: Mapped[str] = mapped_column(primary_key=True)
    task_id: Mapped[str] = mapped_column(primary_key=True)
    idx: Mapped[int] = mapped_column(primary_key=True)
    task_path: Mapped[str]
    channel: Mapped[str]
    type: Mapped[str]
    data: Mapped[bytes]


class Feedback(Base):
    """What a person, rule or judge said about a run. One per run, source and author."""

    __tablename__ = "feedback"
    __table_args__ = (
        UniqueConstraint("run_id", "source", "author"),
        Index("feedback_tenant_created", "tenant", "created_at"),
    )

    feedback_id: Mapped[str] = mapped_column(primary_key=True)
    tenant: Mapped[str]
    run_id: Mapped[str] = mapped_column(ForeignKey("run.run_id"))
    agent: Mapped[str]
    version: Mapped[str]
    label: Mapped[str]
    source: Mapped[str]
    error_type: Mapped[str | None]
    reason: Mapped[str | None]
    author: Mapped[str]
    created_at: Mapped[datetime] = mapped_column(server_default=func.now())


class WebhookEvent(Base):
    """A raw event as it arrived (encrypted), and what became of it."""

    __tablename__ = "webhook_event"
    __table_args__ = (UniqueConstraint("source", "digest"),)

    event_id: Mapped[str] = mapped_column(primary_key=True)
    source: Mapped[str]
    digest: Mapped[str]
    event_type: Mapped[str]
    body: Mapped[bytes]
    outcome: Mapped[str]
    run_id: Mapped[str | None]
    received_at: Mapped[datetime] = mapped_column(server_default=func.now())


class CatalogChange(Base):
    """A pull request the console asked for."""

    __tablename__ = "catalog_change"

    change_id: Mapped[str] = mapped_column(primary_key=True)
    tenant: Mapped[str]
    agent: Mapped[str]
    author: Mapped[str]
    request_hash: Mapped[str]
    number: Mapped[int]
    url: Mapped[str]
    created_at: Mapped[datetime] = mapped_column(server_default=func.now())
