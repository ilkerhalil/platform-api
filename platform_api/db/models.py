from datetime import datetime
from typing import Any

from sqlalchemy import DateTime, ForeignKey, Index, func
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
    __table_args__ = (Index("run_tenant_created", "tenant", "created_at"),)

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
    last_seq: Mapped[int] = mapped_column(default=0)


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
