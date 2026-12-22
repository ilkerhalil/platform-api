"""Run, run events, idempotency keys, subject mapping and the Procrastinate queue."""

import sqlalchemy as sa
from alembic import op
from procrastinate.schema import SchemaManager
from sqlalchemy.dialects.postgresql import JSONB

revision = "0001"
down_revision = None

_TIME = sa.DateTime(timezone=True)


def _created_at() -> sa.Column[object]:
    return sa.Column("created_at", _TIME, nullable=False, server_default=sa.func.now())


def upgrade() -> None:
    op.create_table(
        "run",
        sa.Column("run_id", sa.String, primary_key=True),
        *[
            sa.Column(name, sa.String, nullable=False)
            for name in (
                "tenant",
                "agent",
                "version",
                "package_digest",
                "env",
                "status",
                "subject_type",
                "subject_hash",
                "trigger",
                "trace_id",
            )
        ],
        sa.Column("parent_run_id", sa.String),
        sa.Column("chain", JSONB, nullable=False),
        sa.Column("pilot_group", sa.String),
        sa.Column("cost_usd", sa.Float, nullable=False),
        sa.Column("input", JSONB, nullable=False),
        sa.Column("result", JSONB),
        sa.Column("error", JSONB),
        sa.Column("max_seconds", sa.Integer, nullable=False),
        sa.Column("max_steps", sa.Integer, nullable=False),
        sa.Column("budget_usd", sa.Float, nullable=False),
        _created_at(),
        sa.Column("started_at", _TIME),
        sa.Column("finished_at", _TIME),
        sa.Column("box_created_at", _TIME),
        sa.Column("heartbeat_at", _TIME),
        sa.Column("last_seq", sa.Integer, nullable=False),
    )
    op.create_index("run_tenant_created", "run", ["tenant", "created_at"])
    op.create_table(
        "run_event",
        sa.Column("run_id", sa.String, sa.ForeignKey("run.run_id"), primary_key=True),
        sa.Column("seq", sa.Integer, primary_key=True, autoincrement=False),
        sa.Column("type", sa.String, nullable=False),
        sa.Column("ts", _TIME, nullable=False),
        sa.Column("data", JSONB, nullable=False),
    )
    op.execute(
        "CREATE FUNCTION run_event_append_only() RETURNS trigger LANGUAGE plpgsql AS "
        "$$ BEGIN RAISE EXCEPTION 'run_event is append-only'; END $$"
    )
    op.execute(
        "CREATE TRIGGER run_event_append_only BEFORE UPDATE OR DELETE ON run_event "
        "FOR EACH ROW EXECUTE FUNCTION run_event_append_only()"
    )
    op.create_table(
        "idempotency_key",
        sa.Column("tenant", sa.String, primary_key=True),
        sa.Column("caller", sa.String, primary_key=True),
        sa.Column("key", sa.String, primary_key=True),
        sa.Column("request_hash", sa.String, nullable=False),
        sa.Column("run_id", sa.String, nullable=False),
        _created_at(),
    )
    op.create_table(
        "subject",
        sa.Column("pseudonym", sa.String, primary_key=True),
        sa.Column("tenant", sa.String, nullable=False),
        sa.Column("subject_type", sa.String, nullable=False),
        sa.Column("subject_id", sa.String, nullable=False),
    )
    # The raw cursor runs the multi-statement script without parameter parsing.
    op.get_bind().connection.cursor().execute(SchemaManager.get_schema())
