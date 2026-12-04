"""Initial VoiceGuard schema.

Revision ID: 0001_initial
Revises:
Create Date: 2026-12-04
"""

import sqlalchemy as sa
from alembic import op

revision = "0001_initial"
down_revision = None
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "calls",
        sa.Column("call_id", sa.String(length=128), primary_key=True),
        sa.Column("agent_id", sa.String(length=128), nullable=False),
        sa.Column("status", sa.String(length=32), nullable=False, server_default="PENDING"),
        sa.Column("last_processed_sequence", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("active_policy_version", sa.String(length=64), nullable=True),
        sa.Column("metadata_json", sa.JSON(), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False),
    )
    op.create_index("ix_calls_agent_id", "calls", ["agent_id"])
    op.create_index("ix_calls_status", "calls", ["status"])

    op.create_table(
        "transcript_events",
        sa.Column("id", sa.String(length=36), primary_key=True),
        sa.Column("event_id", sa.String(length=128), nullable=False, unique=True),
        sa.Column(
            "call_id", sa.String(length=128), sa.ForeignKey("calls.call_id", ondelete="CASCADE"), nullable=False
        ),
        sa.Column("agent_id", sa.String(length=128), nullable=False),
        sa.Column("sequence_number", sa.Integer(), nullable=False),
        sa.Column("speaker", sa.String(length=16), nullable=False),
        sa.Column("text", sa.Text(), nullable=False),
        sa.Column("event_timestamp", sa.DateTime(timezone=True), nullable=False),
        sa.Column("metadata_json", sa.JSON(), nullable=False),
        sa.Column("payload_hash", sa.String(length=64), nullable=False),
        sa.Column("processing_status", sa.String(length=32), nullable=False, server_default="ACCEPTED"),
        sa.Column("received_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("processed_at", sa.DateTime(timezone=True), nullable=True),
        sa.UniqueConstraint("call_id", "sequence_number", name="uq_transcript_call_seq"),
    )
    op.create_index("ix_transcript_events_event_id", "transcript_events", ["event_id"])
    op.create_index("ix_transcript_events_call_id", "transcript_events", ["call_id"])
    op.create_index("ix_transcript_events_agent_id", "transcript_events", ["agent_id"])
    op.create_index("ix_transcript_events_processing_status", "transcript_events", ["processing_status"])
    op.create_index("ix_transcript_call_seq", "transcript_events", ["call_id", "sequence_number"])

    op.create_table(
        "policies",
        sa.Column("policy_id", sa.String(length=32), primary_key=True),
        sa.Column("name", sa.String(length=128), nullable=False),
        sa.Column("description", sa.Text(), nullable=False),
        sa.Column("current_version", sa.String(length=32), nullable=False),
        sa.Column("enabled", sa.Boolean(), nullable=False, server_default=sa.true()),
        sa.Column("approved_by_yubi", sa.Boolean(), nullable=False, server_default=sa.false()),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False),
    )

    op.create_table(
        "policy_versions",
        sa.Column("id", sa.String(length=36), primary_key=True),
        sa.Column(
            "policy_id",
            sa.String(length=32),
            sa.ForeignKey("policies.policy_id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column("version", sa.String(length=32), nullable=False),
        sa.Column("bundle_version", sa.String(length=64), nullable=False),
        sa.Column("checksum", sa.String(length=64), nullable=False),
        sa.Column("definition_json", sa.JSON(), nullable=False),
        sa.Column("source_provenance", sa.Text(), nullable=False),
        sa.Column("approved_by_yubi", sa.Boolean(), nullable=False, server_default=sa.false()),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.UniqueConstraint("policy_id", "version", "bundle_version", name="uq_policy_version_bundle"),
    )
    op.create_index("ix_policy_versions_policy_id", "policy_versions", ["policy_id"])
    op.create_index("ix_policy_versions_bundle_version", "policy_versions", ["bundle_version"])

    op.create_table(
        "audit_runs",
        sa.Column("audit_run_id", sa.String(length=36), primary_key=True),
        sa.Column(
            "call_id", sa.String(length=128), sa.ForeignKey("calls.call_id", ondelete="CASCADE"), nullable=False
        ),
        sa.Column(
            "event_id",
            sa.String(length=128),
            sa.ForeignKey("transcript_events.event_id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column("policy_bundle_version", sa.String(length=64), nullable=False),
        sa.Column("policy_versions_snapshot", sa.JSON(), nullable=False),
        sa.Column("deterministic_status", sa.String(length=32), nullable=False),
        sa.Column("ai_status", sa.String(length=32), nullable=False, server_default="DISABLED"),
        sa.Column("ai_model", sa.String(length=128), nullable=True),
        sa.Column("ai_prompt_version", sa.String(length=32), nullable=True),
        sa.Column("ai_raw_response", sa.JSON(), nullable=True),
        sa.Column("final_status", sa.String(length=32), nullable=False),
        sa.Column("latency_ms", sa.Float(), nullable=True),
        sa.Column("started_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("completed_at", sa.DateTime(timezone=True), nullable=True),
        sa.UniqueConstraint("event_id", "policy_bundle_version", name="uq_audit_run_event_policy"),
    )
    op.create_index("ix_audit_runs_call_id", "audit_runs", ["call_id"])
    op.create_index("ix_audit_runs_event_id", "audit_runs", ["event_id"])
    op.create_index("ix_audit_runs_policy_bundle_version", "audit_runs", ["policy_bundle_version"])
    op.create_index("ix_audit_runs_final_status", "audit_runs", ["final_status"])

    op.create_table(
        "violations",
        sa.Column("violation_id", sa.String(length=36), primary_key=True),
        sa.Column(
            "audit_run_id",
            sa.String(length=36),
            sa.ForeignKey("audit_runs.audit_run_id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column(
            "call_id", sa.String(length=128), sa.ForeignKey("calls.call_id", ondelete="CASCADE"), nullable=False
        ),
        sa.Column(
            "event_id",
            sa.String(length=128),
            sa.ForeignKey("transcript_events.event_id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column("policy_id", sa.String(length=32), nullable=False),
        sa.Column("policy_version", sa.String(length=32), nullable=False),
        sa.Column("rule_id", sa.String(length=64), nullable=False),
        sa.Column("severity", sa.String(length=16), nullable=False),
        sa.Column("status", sa.String(length=32), nullable=False),
        sa.Column("detection_method", sa.String(length=32), nullable=False),
        sa.Column("speaker", sa.String(length=16), nullable=False),
        sa.Column("evidence_text", sa.Text(), nullable=False),
        sa.Column("start_offset", sa.Integer(), nullable=False),
        sa.Column("end_offset", sa.Integer(), nullable=False),
        sa.Column("event_timestamp", sa.DateTime(timezone=True), nullable=False),
        sa.Column("rationale", sa.Text(), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.UniqueConstraint(
            "call_id",
            "event_id",
            "policy_id",
            "rule_id",
            "start_offset",
            "end_offset",
            name="uq_violation_idempotency",
        ),
    )
    op.create_index("ix_violations_audit_run_id", "violations", ["audit_run_id"])
    op.create_index("ix_violations_call_id", "violations", ["call_id"])
    op.create_index("ix_violations_event_id", "violations", ["event_id"])
    op.create_index("ix_violations_policy_id", "violations", ["policy_id"])
    op.create_index("ix_violations_severity", "violations", ["severity"])
    op.create_index("ix_violations_status", "violations", ["status"])
    op.create_index("ix_violations_policy_severity", "violations", ["policy_id", "severity"])

    op.create_table(
        "outbox_events",
        sa.Column("outbox_id", sa.String(length=36), primary_key=True),
        sa.Column(
            "event_id",
            sa.String(length=128),
            sa.ForeignKey("transcript_events.event_id", ondelete="CASCADE"),
            nullable=False,
            unique=True,
        ),
        sa.Column("aggregate_id", sa.String(length=128), nullable=False),
        sa.Column("topic", sa.String(length=128), nullable=False),
        sa.Column("partition_key", sa.String(length=128), nullable=False),
        sa.Column("payload", sa.JSON(), nullable=False),
        sa.Column("status", sa.String(length=32), nullable=False, server_default="PENDING"),
        sa.Column("retry_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("next_attempt_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("last_error", sa.Text(), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("published_at", sa.DateTime(timezone=True), nullable=True),
    )
    op.create_index("ix_outbox_events_aggregate_id", "outbox_events", ["aggregate_id"])
    op.create_index("ix_outbox_events_status", "outbox_events", ["status"])
    op.create_index("ix_outbox_status_next_attempt", "outbox_events", ["status", "next_attempt_at"])

    op.create_table(
        "processing_failures",
        sa.Column("failure_id", sa.String(length=36), primary_key=True),
        sa.Column("event_id", sa.String(length=128), nullable=False),
        sa.Column("call_id", sa.String(length=128), nullable=False),
        sa.Column("stage", sa.String(length=32), nullable=False),
        sa.Column("error_type", sa.String(length=128), nullable=False),
        sa.Column("error_message", sa.Text(), nullable=False),
        sa.Column("retry_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("is_dead_letter", sa.Boolean(), nullable=False, server_default=sa.false()),
        sa.Column("payload", sa.JSON(), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
    )
    op.create_index("ix_processing_failures_event_id", "processing_failures", ["event_id"])
    op.create_index("ix_processing_failures_call_id", "processing_failures", ["call_id"])
    op.create_index("ix_processing_failures_stage", "processing_failures", ["stage"])
    op.create_index("ix_processing_failures_is_dead_letter", "processing_failures", ["is_dead_letter"])


def downgrade() -> None:
    op.drop_table("processing_failures")
    op.drop_table("outbox_events")
    op.drop_table("violations")
    op.drop_table("audit_runs")
    op.drop_table("policy_versions")
    op.drop_table("policies")
    op.drop_table("transcript_events")
    op.drop_table("calls")
