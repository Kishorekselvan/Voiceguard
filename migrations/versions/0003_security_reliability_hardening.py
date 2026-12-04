"""Add workflow_events, audit_result_outbox, policy_bundles, lease tokens, concurrency & JSONB alignment.

Revision ID: 0003_security_hardening
Revises: 0002_outbox_lease
Create Date: 2026-12-04
"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision = "0003_security_hardening"
down_revision = "0002_outbox_lease"
branch_labels = None
depends_on = None

JSON_TYPE = sa.JSON().with_variant(postgresql.JSONB(), "postgresql")


def upgrade() -> None:
    bind = op.get_bind()
    is_pg = bind.dialect.name == "postgresql"

    op.add_column(
        "calls",
        sa.Column("audit_generation", sa.Integer(), nullable=False, server_default="0"),
    )
    op.add_column(
        "audit_runs",
        sa.Column("audit_generation", sa.Integer(), nullable=False, server_default="1"),
    )
    op.add_column(
        "audit_runs",
        sa.Column("ai_guard_status", sa.String(length=32), nullable=True),
    )
    op.add_column(
        "audit_runs",
        sa.Column("ai_context_truncated", sa.Boolean(), nullable=False, server_default=sa.false()),
    )
    op.add_column(
        "outbox_events",
        sa.Column("lease_token", sa.String(length=64), nullable=True),
    )

    op.create_table(
        "workflow_events",
        sa.Column("workflow_event_id", sa.String(length=36), primary_key=True),
        sa.Column("external_event_id", sa.String(length=128), nullable=False, unique=True),
        sa.Column(
            "call_id",
            sa.String(length=128),
            sa.ForeignKey("calls.call_id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column("event_type", sa.String(length=64), nullable=False),
        sa.Column("verification_session_id", sa.String(length=128), nullable=True),
        sa.Column("verification_generation", sa.Integer(), nullable=True),
        sa.Column("permitted_actions", JSON_TYPE, nullable=False),
        sa.Column("expires_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("actor_role", sa.String(length=32), nullable=False),
        sa.Column("actor_id", sa.String(length=128), nullable=False),
        sa.Column("provenance", sa.String(length=128), nullable=False),
        sa.Column("payload_hash", sa.String(length=64), nullable=False),
        sa.Column("payload", JSON_TYPE, nullable=False),
        sa.Column("occurred_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
    )
    op.create_index("ix_workflow_events_external_event_id", "workflow_events", ["external_event_id"])
    op.create_index("ix_workflow_events_call_id", "workflow_events", ["call_id"])
    op.create_index("ix_workflow_events_event_type", "workflow_events", ["event_type"])
    op.create_index("ix_workflow_call_occurred", "workflow_events", ["call_id", "occurred_at"])

    op.create_table(
        "audit_result_outbox",
        sa.Column("outbox_id", sa.String(length=36), primary_key=True),
        sa.Column("idempotency_key", sa.String(length=128), nullable=False, unique=True),
        sa.Column(
            "audit_run_id",
            sa.String(length=36),
            sa.ForeignKey("audit_runs.audit_run_id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column("call_id", sa.String(length=128), nullable=False),
        sa.Column("event_id", sa.String(length=128), nullable=False),
        sa.Column("topic", sa.String(length=128), nullable=False),
        sa.Column("partition_key", sa.String(length=128), nullable=False),
        sa.Column("payload", JSON_TYPE, nullable=False),
        sa.Column("status", sa.String(length=32), nullable=False, server_default="PENDING"),
        sa.Column("retry_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("next_attempt_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("locked_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("locked_by", sa.String(length=128), nullable=True),
        sa.Column("lease_token", sa.String(length=64), nullable=True),
        sa.Column("last_error", sa.Text(), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("published_at", sa.DateTime(timezone=True), nullable=True),
    )
    op.create_index("ix_audit_result_outbox_audit_run_id", "audit_result_outbox", ["audit_run_id"])
    op.create_index("ix_audit_result_outbox_call_id", "audit_result_outbox", ["call_id"])
    op.create_index("ix_audit_result_outbox_event_id", "audit_result_outbox", ["event_id"])
    op.create_index("ix_audit_result_outbox_status", "audit_result_outbox", ["status"])
    op.create_index("ix_audit_outbox_status_next", "audit_result_outbox", ["status", "next_attempt_at"])
    op.create_index("ix_audit_outbox_status_locked", "audit_result_outbox", ["status", "locked_at"])

    op.create_table(
        "policy_bundles",
        sa.Column("bundle_version", sa.String(length=64), primary_key=True),
        sa.Column("provenance", sa.Text(), nullable=False),
        sa.Column("bundle_checksum", sa.String(length=64), nullable=False),
        sa.Column("policy_count", sa.Integer(), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
    )

    if is_pg:
        for table_name, col_name in (
            ("calls", "metadata_json"),
            ("transcript_events", "metadata_json"),
            ("policy_versions", "definition_json"),
            ("audit_runs", "policy_versions_snapshot"),
            ("audit_runs", "ai_raw_response"),
            ("outbox_events", "payload"),
            ("processing_failures", "payload"),
        ):
            op.execute(f"ALTER TABLE {table_name} ALTER COLUMN {col_name} TYPE JSONB USING {col_name}::jsonb")


def downgrade() -> None:
    bind = op.get_bind()
    if bind.dialect.name == "postgresql":
        for table_name, col_name in (
            ("processing_failures", "payload"),
            ("outbox_events", "payload"),
            ("audit_runs", "ai_raw_response"),
            ("audit_runs", "policy_versions_snapshot"),
            ("policy_versions", "definition_json"),
            ("transcript_events", "metadata_json"),
            ("calls", "metadata_json"),
        ):
            op.execute(f"ALTER TABLE {table_name} ALTER COLUMN {col_name} TYPE JSON USING {col_name}::json")

    op.drop_table("policy_bundles")
    op.drop_table("audit_result_outbox")
    op.drop_table("workflow_events")
    op.drop_column("outbox_events", "lease_token")
    op.drop_column("audit_runs", "ai_context_truncated")
    op.drop_column("audit_runs", "ai_guard_status")
    op.drop_column("audit_runs", "audit_generation")
    op.drop_column("calls", "audit_generation")
