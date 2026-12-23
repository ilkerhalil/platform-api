"""Flows: flow_run and flow_step."""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import JSONB

revision = "0010"
down_revision = "0002"

_TIME = sa.DateTime(timezone=True)


def _strings(*names: str, nullable: bool = False) -> list[sa.Column[str]]:
    return [sa.Column(name, sa.String, nullable=nullable) for name in names]


def _json(name: str, *, nullable: bool = False) -> sa.Column[object]:
    return sa.Column(name, JSONB(none_as_null=True), nullable=nullable)


def _created() -> sa.Column[object]:
    return sa.Column("created_at", _TIME, nullable=False, server_default=sa.func.now())


def upgrade() -> None:
    op.create_table(
        "flow_run",
        sa.Column("flow_run_id", sa.String, primary_key=True),
        *_strings("tenant", "flow"),
        _json("definition"),
        *_strings("env", "status", "subject_type", "subject_id", "subject_hash", "caller_name"),
        *_strings("pilot_group", nullable=True),
        _json("input"),
        _json("rounds"),
        _json("loops"),
        sa.Column("pending", sa.Boolean, nullable=False),
        sa.Column("deadline", _TIME),
        _json("error", nullable=True),
        _created(),
        sa.Column("finished_at", _TIME),
    )
    op.create_index("flow_run_tenant_created", "flow_run", ["tenant", "created_at"])
    op.create_index("flow_run_status", "flow_run", ["status"])
    op.create_table(
        "flow_step",
        sa.Column(
            "flow_run_id", sa.String, sa.ForeignKey("flow_run.flow_run_id"), primary_key=True
        ),
        sa.Column("step_id", sa.String, primary_key=True),
        sa.Column("round", sa.Integer, primary_key=True),
        *_strings("status"),
        sa.Column("run_id", sa.String, sa.ForeignKey("run.run_id")),
        _json("output", nullable=True),
        sa.Column("tainted", sa.Boolean, nullable=False, server_default="false"),
        *_strings("reason", "decided_by", "comment", nullable=True),
        _created(),
    )
