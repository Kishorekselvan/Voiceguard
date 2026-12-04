"""Add ai_review_tasks table for mandatory contextual AI & Llama Guard evaluations.

Revision ID: 0004_mandatory_ai
Revises: 0003_security_hardening
Create Date: 2026-12-04
"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision = "0004_mandatory_ai"
down_revision = "0003_security_hardening"
branch_labels = None
depends_on = None

JSON_TYPE = sa.JSON().with_variant(postgresql.JSONB(), "postgresql")


def upgrade() -> None:
    op.create_table(
        "ai_review_tasks",
        sa.Column("ai_task_id", sa.String(length=36), primary_key=True),
        sa.Column("idempotency_key", sa.String(length=192), nullable=False),
        sa.Column(
            "call_id",
            sa.String(length=128),
            sa.ForeignKey("calls.call_id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column(
            "audit_run_id",
            sa.String(length=36),
            sa.ForeignKey("audit_runs.audit_run_id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column("event_id", sa.String(length=128), nullable=False),
        sa.Column("source_event_ids", JSON_TYPE, nullable=False),
        sa.Column("policy_bundle_version", sa.String(length=64), nullable=False),
        sa.Column("policy_ids", JSON_TYPE, nullable=False),
        sa.Column("review_purpose", sa.String(length=32), nullable=False, server_default="EVENT_CONTEXTUAL"),
        sa.Column("context_digest", sa.String(length=64), nullable=False),
        sa.Column("status", sa.String(length=32), nullable=False, server_default="PENDING"),
        sa.Column("model_name", sa.String(length=128), nullable=True),
        sa.Column("model_version", sa.String(length=64), nullable=True),
        sa.Column("prompt_version", sa.String(length=32), nullable=True),
        sa.Column("contextual_verdict", sa.String(length=32), nullable=True),
        sa.Column("confidence", sa.Float(), nullable=True),
        sa.Column("evidence_references", JSON_TYPE, nullable=True),
        sa.Column("safety_classification", JSON_TYPE, nullable=True),
        sa.Column("inference_latency_ms", sa.Float(), nullable=True),
        sa.Column("retry_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("next_attempt_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("error_message", sa.Text(), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("completed_at", sa.DateTime(timezone=True), nullable=True),
    )
    op.create_index("ix_ai_review_tasks_idempotency_key", "ai_review_tasks", ["idempotency_key"], unique=True)
    op.create_index("ix_ai_review_tasks_call_id", "ai_review_tasks", ["call_id"])
    op.create_index("ix_ai_review_tasks_audit_run_id", "ai_review_tasks", ["audit_run_id"])
    op.create_index("ix_ai_review_tasks_event_id", "ai_review_tasks", ["event_id"])
    op.create_index("ix_ai_review_tasks_status", "ai_review_tasks", ["status"])
    op.create_index("ix_ai_review_status_next_attempt", "ai_review_tasks", ["status", "next_attempt_at"])
    op.create_index("ix_ai_review_call_purpose", "ai_review_tasks", ["call_id", "review_purpose"])


def downgrade() -> None:
    op.drop_index("ix_ai_review_call_purpose", table_name="ai_review_tasks")
    op.drop_index("ix_ai_review_status_next_attempt", table_name="ai_review_tasks")
    op.drop_index("ix_ai_review_tasks_status", table_name="ai_review_tasks")
    op.drop_index("ix_ai_review_tasks_event_id", table_name="ai_review_tasks")
    op.drop_index("ix_ai_review_tasks_audit_run_id", table_name="ai_review_tasks")
    op.drop_index("ix_ai_review_tasks_call_id", table_name="ai_review_tasks")
    op.drop_index("ix_ai_review_tasks_idempotency_key", table_name="ai_review_tasks")
    op.drop_table("ai_review_tasks")
