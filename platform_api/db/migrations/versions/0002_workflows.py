"""Pause and resume: approvals, checkpoints, taint."""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import JSONB

revision = "0002"
down_revision = "0001"

_TIME = sa.DateTime(timezone=True)


def _strings(*names: str) -> list[sa.Column[str]]:
    return [sa.Column(name, sa.String, nullable=False) for name in names]


def _run_id(*, primary_key: bool = False) -> sa.Column[str]:
    return sa.Column(
        "run_id", sa.String, sa.ForeignKey("run.run_id"), primary_key=primary_key, nullable=False
    )


def upgrade() -> None:
    op.add_column("run", sa.Column("attempt", sa.Integer, nullable=False, server_default="1"))
    op.add_column("run", sa.Column("attempt_started_at", _TIME))
    op.add_column("run", sa.Column("seconds_used", sa.Float, nullable=False, server_default="0"))
    op.add_column("run", sa.Column("tainted", sa.Boolean, nullable=False, server_default="false"))
    op.add_column("run", sa.Column("team", sa.String, nullable=False, server_default=""))
    op.add_column("run", sa.Column("priority", sa.Integer, nullable=False, server_default="0"))
    op.add_column("run", sa.Column("ready_at", _TIME))
    op.add_column("run", sa.Column("slot", sa.Boolean, nullable=False, server_default="false"))
    op.add_column("run", sa.Column("borrowed", sa.Boolean, nullable=False, server_default="false"))
    op.add_column("run", sa.Column("caller_name", sa.String, nullable=False, server_default=""))
    op.add_column(
        "run", sa.Column("peer_budget_usd", sa.Float, nullable=False, server_default="0")
    )
    op.add_column("run", sa.Column("own_scopes", JSONB))
    op.add_column("run", sa.Column("scope_ceiling", JSONB))
    op.create_index("run_parent", "run", ["parent_run_id"])
    op.create_index("run_team_created", "run", ["tenant", "team", "created_at"])
    op.create_index(
        "run_ready", "run", ["ready_at"], postgresql_where=sa.text("ready_at IS NOT NULL")
    )
    op.create_index("run_slot", "run", ["tenant", "team"], postgresql_where=sa.text("slot"))
    op.create_table(
        "approval",
        sa.Column("approval_id", sa.String, primary_key=True),
        _run_id(),
        sa.Column("attempt", sa.Integer, nullable=False),
        *_strings("tenant", "agent", "tool", "tool_call_id", "args_digest"),
        sa.Column("arguments", sa.LargeBinary, nullable=False),
        sa.Column("summary", sa.LargeBinary, nullable=False),
        sa.Column("tainted", sa.Boolean, nullable=False),
        *_strings("status", "requested_by"),
        sa.Column("decided_by", sa.String),
        sa.Column("reason", sa.String),
        sa.Column("expires_at", _TIME, nullable=False),
        sa.Column("used_at", _TIME),
        sa.Column("created_at", _TIME, nullable=False, server_default=sa.func.now()),
    )
    op.create_index("approval_tenant_status", "approval", ["tenant", "status", "created_at"])
    op.create_index("approval_run", "approval", ["run_id"])
    op.create_table(
        "checkpoint",
        _run_id(primary_key=True),
        sa.Column("ns", sa.String, primary_key=True),
        sa.Column("checkpoint_id", sa.String, primary_key=True),
        sa.Column("seq", sa.Integer, sa.Identity(), nullable=False),
        sa.Column("parent_id", sa.String),
        *_strings("type", "metadata_type"),
        sa.Column("data", sa.LargeBinary, nullable=False),
        sa.Column("metadata_data", sa.LargeBinary, nullable=False),
    )
    op.create_table(
        "checkpoint_write",
        _run_id(primary_key=True),
        sa.Column("ns", sa.String, primary_key=True),
        sa.Column("checkpoint_id", sa.String, primary_key=True),
        sa.Column("task_id", sa.String, primary_key=True),
        sa.Column("idx", sa.Integer, primary_key=True, autoincrement=False),
        *_strings("task_path", "channel", "type"),
        sa.Column("data", sa.LargeBinary, nullable=False),
    )
    op.create_table(
        "feedback",
        sa.Column("feedback_id", sa.String, primary_key=True),
        _run_id(),
        *_strings("tenant", "agent", "version", "label", "source", "author"),
        sa.Column("error_type", sa.String),
        sa.Column("reason", sa.String),
        sa.Column("created_at", _TIME, nullable=False, server_default=sa.func.now()),
        sa.UniqueConstraint("run_id", "source", "author"),
    )
    op.create_index("feedback_tenant_created", "feedback", ["tenant", "created_at"])
    op.create_table(
        "webhook_event",
        sa.Column("event_id", sa.String, primary_key=True),
        *_strings("source", "digest", "event_type", "outcome"),
        sa.Column("body", sa.LargeBinary, nullable=False),
        sa.Column("run_id", sa.String),
        sa.Column("received_at", _TIME, nullable=False, server_default=sa.func.now()),
        sa.UniqueConstraint("source", "digest"),
    )
    op.create_table(
        "catalog_change",
        sa.Column("change_id", sa.String, primary_key=True),
        *_strings("tenant", "agent", "author", "request_hash", "url"),
        sa.Column("number", sa.Integer, nullable=False),
        sa.Column("created_at", _TIME, nullable=False, server_default=sa.func.now()),
    )
