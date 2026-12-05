"""Normalized SQLAlchemy ORM models for VoiceGuard."""

from datetime import UTC, datetime
from typing import Any
from uuid import uuid4

from sqlalchemy import (
    JSON,
    Boolean,
    DateTime,
    Float,
    ForeignKey,
    Index,
    Integer,
    String,
    Text,
    UniqueConstraint,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, relationship


def utc_now() -> datetime:
    return datetime.now(UTC)


def gen_uuid() -> str:
    return str(uuid4())


JSONType = JSON().with_variant(JSONB(), "postgresql")


class Base(DeclarativeBase):
    """Declarative base for all VoiceGuard tables."""


class Call(Base):
    __tablename__ = "calls"

    call_id: Mapped[str] = mapped_column(String(128), primary_key=True)
    agent_id: Mapped[str] = mapped_column(String(128), index=True, nullable=False)
    status: Mapped[str] = mapped_column(String(32), index=True, default="PENDING", nullable=False)
    last_processed_sequence: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    audit_generation: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    active_policy_version: Mapped[str | None] = mapped_column(String(64), nullable=True)
    metadata_json: Mapped[dict[str, Any]] = mapped_column(JSONType, default=dict, nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utc_now, nullable=False)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utc_now, onupdate=utc_now, nullable=False
    )

    events: Mapped[list["TranscriptEvent"]] = relationship(back_populates="call")
    audit_runs: Mapped[list["AuditRun"]] = relationship(back_populates="call")
    violations: Mapped[list["Violation"]] = relationship(back_populates="call")
    workflow_events: Mapped[list["WorkflowEvent"]] = relationship(back_populates="call")


class TranscriptEvent(Base):
    __tablename__ = "transcript_events"
    __table_args__ = (
        UniqueConstraint("call_id", "sequence_number", name="uq_transcript_call_seq"),
        Index("ix_transcript_call_seq", "call_id", "sequence_number"),
    )

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=gen_uuid)
    event_id: Mapped[str] = mapped_column(String(128), unique=True, index=True, nullable=False)
    call_id: Mapped[str] = mapped_column(
        String(128), ForeignKey("calls.call_id", ondelete="CASCADE"), index=True, nullable=False
    )
    agent_id: Mapped[str] = mapped_column(String(128), index=True, nullable=False)
    sequence_number: Mapped[int] = mapped_column(Integer, nullable=False)
    speaker: Mapped[str] = mapped_column(String(16), nullable=False)
    text: Mapped[str] = mapped_column(Text, nullable=False)
    event_timestamp: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    metadata_json: Mapped[dict[str, Any]] = mapped_column(JSONType, default=dict, nullable=False)
    payload_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    processing_status: Mapped[str] = mapped_column(String(32), index=True, default="ACCEPTED", nullable=False)
    received_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utc_now, nullable=False)
    processed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)

    call: Mapped["Call"] = relationship(back_populates="events")


class Policy(Base):
    __tablename__ = "policies"

    policy_id: Mapped[str] = mapped_column(String(32), primary_key=True)
    name: Mapped[str] = mapped_column(String(128), nullable=False)
    description: Mapped[str] = mapped_column(Text, nullable=False)
    current_version: Mapped[str] = mapped_column(String(32), nullable=False)
    enabled: Mapped[bool] = mapped_column(Boolean, default=True, nullable=False)
    approved_by_yubi: Mapped[bool] = mapped_column(Boolean, default=False, nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utc_now, nullable=False)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utc_now, onupdate=utc_now, nullable=False
    )

    versions: Mapped[list["PolicyVersion"]] = relationship(back_populates="policy")


class PolicyVersion(Base):
    __tablename__ = "policy_versions"
    __table_args__ = (UniqueConstraint("policy_id", "version", "bundle_version", name="uq_policy_version_bundle"),)

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=gen_uuid)
    policy_id: Mapped[str] = mapped_column(
        String(32), ForeignKey("policies.policy_id", ondelete="CASCADE"), index=True, nullable=False
    )
    version: Mapped[str] = mapped_column(String(32), nullable=False)
    bundle_version: Mapped[str] = mapped_column(String(64), index=True, nullable=False)
    checksum: Mapped[str] = mapped_column(String(64), nullable=False)
    definition_json: Mapped[dict[str, Any]] = mapped_column(JSONType, nullable=False)
    source_provenance: Mapped[str] = mapped_column(Text, nullable=False)
    approved_by_yubi: Mapped[bool] = mapped_column(Boolean, default=False, nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utc_now, nullable=False)

    policy: Mapped["Policy"] = relationship(back_populates="versions")


class AuditRun(Base):
    __tablename__ = "audit_runs"
    __table_args__ = (UniqueConstraint("event_id", "policy_bundle_version", name="uq_audit_run_event_policy"),)

    audit_run_id: Mapped[str] = mapped_column(String(36), primary_key=True, default=gen_uuid)
    call_id: Mapped[str] = mapped_column(
        String(128), ForeignKey("calls.call_id", ondelete="CASCADE"), index=True, nullable=False
    )
    event_id: Mapped[str] = mapped_column(
        String(128),
        ForeignKey("transcript_events.event_id", ondelete="CASCADE"),
        index=True,
        nullable=False,
    )
    policy_bundle_version: Mapped[str] = mapped_column(String(64), index=True, nullable=False)
    policy_versions_snapshot: Mapped[dict[str, str]] = mapped_column(JSONType, nullable=False)
    audit_generation: Mapped[int] = mapped_column(Integer, default=1, nullable=False)
    deterministic_status: Mapped[str] = mapped_column(String(32), nullable=False)
    ai_status: Mapped[str] = mapped_column(String(32), default="DISABLED", nullable=False)
    ai_model: Mapped[str | None] = mapped_column(String(128), nullable=True)
    ai_prompt_version: Mapped[str | None] = mapped_column(String(32), nullable=True)
    ai_guard_status: Mapped[str | None] = mapped_column(String(32), nullable=True)
    ai_context_truncated: Mapped[bool] = mapped_column(Boolean, default=False, nullable=False)
    ai_raw_response: Mapped[dict[str, Any] | None] = mapped_column(JSONType, nullable=True)
    final_status: Mapped[str] = mapped_column(String(32), index=True, nullable=False)
    latency_ms: Mapped[float | None] = mapped_column(Float, nullable=True)
    started_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utc_now, nullable=False)
    completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)

    call: Mapped["Call"] = relationship(back_populates="audit_runs")
    violations: Mapped[list["Violation"]] = relationship(back_populates="audit_run")


class Violation(Base):
    __tablename__ = "violations"
    __table_args__ = (
        UniqueConstraint(
            "call_id",
            "event_id",
            "policy_id",
            "rule_id",
            "start_offset",
            "end_offset",
            name="uq_violation_idempotency",
        ),
        Index("ix_violations_policy_severity", "policy_id", "severity"),
    )

    violation_id: Mapped[str] = mapped_column(String(36), primary_key=True, default=gen_uuid)
    audit_run_id: Mapped[str] = mapped_column(
        String(36),
        ForeignKey("audit_runs.audit_run_id", ondelete="CASCADE"),
        index=True,
        nullable=False,
    )
    call_id: Mapped[str] = mapped_column(
        String(128), ForeignKey("calls.call_id", ondelete="CASCADE"), index=True, nullable=False
    )
    event_id: Mapped[str] = mapped_column(
        String(128),
        ForeignKey("transcript_events.event_id", ondelete="CASCADE"),
        index=True,
        nullable=False,
    )
    policy_id: Mapped[str] = mapped_column(String(32), index=True, nullable=False)
    policy_version: Mapped[str] = mapped_column(String(32), nullable=False)
    rule_id: Mapped[str] = mapped_column(String(64), nullable=False)
    severity: Mapped[str] = mapped_column(String(16), index=True, nullable=False)
    status: Mapped[str] = mapped_column(String(32), index=True, nullable=False)
    detection_method: Mapped[str] = mapped_column(String(32), nullable=False)
    speaker: Mapped[str] = mapped_column(String(16), nullable=False)
    evidence_text: Mapped[str] = mapped_column(Text, nullable=False)
    start_offset: Mapped[int] = mapped_column(Integer, nullable=False)
    end_offset: Mapped[int] = mapped_column(Integer, nullable=False)
    event_timestamp: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    rationale: Mapped[str] = mapped_column(Text, nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utc_now, nullable=False)

    audit_run: Mapped["AuditRun"] = relationship(back_populates="violations")
    call: Mapped["Call"] = relationship(back_populates="violations")


class OutboxEvent(Base):
    __tablename__ = "outbox_events"
    __table_args__ = (
        Index("ix_outbox_status_next_attempt", "status", "next_attempt_at"),
        Index("ix_outbox_status_locked_at", "status", "locked_at"),
    )

    outbox_id: Mapped[str] = mapped_column(String(36), primary_key=True, default=gen_uuid)
    event_id: Mapped[str] = mapped_column(
        String(128),
        ForeignKey("transcript_events.event_id", ondelete="CASCADE"),
        unique=True,
        nullable=False,
    )
    aggregate_id: Mapped[str] = mapped_column(String(128), index=True, nullable=False)
    topic: Mapped[str] = mapped_column(String(128), nullable=False)
    partition_key: Mapped[str] = mapped_column(String(128), nullable=False)
    payload: Mapped[dict[str, Any]] = mapped_column(JSONType, nullable=False)
    status: Mapped[str] = mapped_column(String(32), index=True, default="PENDING", nullable=False)
    retry_count: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    next_attempt_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utc_now, nullable=False)
    locked_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    locked_by: Mapped[str | None] = mapped_column(String(128), nullable=True)
    lease_token: Mapped[str | None] = mapped_column(String(64), nullable=True)
    last_error: Mapped[str | None] = mapped_column(Text, nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utc_now, nullable=False)
    published_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)


class WorkflowEvent(Base):
    """Authenticated workflow-engine state transition events (verification, handover, transfer)."""

    __tablename__ = "workflow_events"
    __table_args__ = (Index("ix_workflow_call_occurred", "call_id", "occurred_at"),)

    workflow_event_id: Mapped[str] = mapped_column(String(36), primary_key=True, default=gen_uuid)
    external_event_id: Mapped[str] = mapped_column(String(128), unique=True, index=True, nullable=False)
    call_id: Mapped[str] = mapped_column(
        String(128), ForeignKey("calls.call_id", ondelete="CASCADE"), index=True, nullable=False
    )
    event_type: Mapped[str] = mapped_column(String(64), index=True, nullable=False)
    verification_session_id: Mapped[str | None] = mapped_column(String(128), nullable=True)
    verification_generation: Mapped[int | None] = mapped_column(Integer, nullable=True)
    permitted_actions: Mapped[list[str]] = mapped_column(JSONType, default=list, nullable=False)
    expires_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    actor_role: Mapped[str] = mapped_column(String(32), nullable=False)
    actor_id: Mapped[str] = mapped_column(String(128), nullable=False)
    provenance: Mapped[str] = mapped_column(String(128), nullable=False)
    payload_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    payload: Mapped[dict[str, Any]] = mapped_column(JSONType, default=dict, nullable=False)
    occurred_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utc_now, nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utc_now, nullable=False)

    call: Mapped["Call"] = relationship(back_populates="workflow_events")


class AuditResultOutbox(Base):
    """Transactional outbox for reliable audit-result Kafka notifications."""

    __tablename__ = "audit_result_outbox"
    __table_args__ = (
        Index("ix_audit_outbox_status_next", "status", "next_attempt_at"),
        Index("ix_audit_outbox_status_locked", "status", "locked_at"),
    )

    outbox_id: Mapped[str] = mapped_column(String(36), primary_key=True, default=gen_uuid)
    idempotency_key: Mapped[str] = mapped_column(String(128), unique=True, nullable=False)
    audit_run_id: Mapped[str] = mapped_column(
        String(36), ForeignKey("audit_runs.audit_run_id", ondelete="CASCADE"), index=True, nullable=False
    )
    call_id: Mapped[str] = mapped_column(String(128), index=True, nullable=False)
    event_id: Mapped[str] = mapped_column(String(128), index=True, nullable=False)
    topic: Mapped[str] = mapped_column(String(128), nullable=False)
    partition_key: Mapped[str] = mapped_column(String(128), nullable=False)
    payload: Mapped[dict[str, Any]] = mapped_column(JSONType, nullable=False)
    status: Mapped[str] = mapped_column(String(32), index=True, default="PENDING", nullable=False)
    retry_count: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    next_attempt_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utc_now, nullable=False)
    locked_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    locked_by: Mapped[str | None] = mapped_column(String(128), nullable=True)
    lease_token: Mapped[str | None] = mapped_column(String(64), nullable=True)
    last_error: Mapped[str | None] = mapped_column(Text, nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utc_now, nullable=False)
    published_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)


class PolicyBundleRecord(Base):
    """Immutable bundle-level metadata, provenance, and whole-bundle SHA-256 checksum."""

    __tablename__ = "policy_bundles"

    bundle_version: Mapped[str] = mapped_column(String(64), primary_key=True)
    provenance: Mapped[str] = mapped_column(Text, nullable=False)
    bundle_checksum: Mapped[str] = mapped_column(String(64), nullable=False)
    policy_count: Mapped[int] = mapped_column(Integer, nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utc_now, nullable=False)


class ProcessingFailure(Base):
    __tablename__ = "processing_failures"

    failure_id: Mapped[str] = mapped_column(String(36), primary_key=True, default=gen_uuid)
    event_id: Mapped[str] = mapped_column(String(128), index=True, nullable=False)
    call_id: Mapped[str] = mapped_column(String(128), index=True, nullable=False)
    stage: Mapped[str] = mapped_column(String(32), index=True, nullable=False)
    error_type: Mapped[str] = mapped_column(String(128), nullable=False)
    error_message: Mapped[str] = mapped_column(Text, nullable=False)
    retry_count: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    is_dead_letter: Mapped[bool] = mapped_column(Boolean, default=False, index=True, nullable=False)
    payload: Mapped[dict[str, Any]] = mapped_column(JSONType, default=dict, nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utc_now, nullable=False)


class AIReviewTask(Base):
    """Durable mandatory contextual AI & Llama Guard evaluation task."""

    __tablename__ = "ai_review_tasks"
    __table_args__ = (
        Index("ix_ai_review_status_next_attempt", "status", "next_attempt_at"),
        Index("ix_ai_review_call_purpose", "call_id", "review_purpose"),
    )

    ai_task_id: Mapped[str] = mapped_column(String(36), primary_key=True, default=gen_uuid)
    idempotency_key: Mapped[str] = mapped_column(String(192), unique=True, index=True, nullable=False)
    call_id: Mapped[str] = mapped_column(
        String(128), ForeignKey("calls.call_id", ondelete="CASCADE"), index=True, nullable=False
    )
    audit_run_id: Mapped[str] = mapped_column(
        String(36), ForeignKey("audit_runs.audit_run_id", ondelete="CASCADE"), index=True, nullable=False
    )
    event_id: Mapped[str] = mapped_column(String(128), index=True, nullable=False)
    source_event_ids: Mapped[list[str]] = mapped_column(JSONType, default=list, nullable=False)
    policy_bundle_version: Mapped[str] = mapped_column(String(64), nullable=False)
    policy_ids: Mapped[list[str]] = mapped_column(JSONType, default=list, nullable=False)
    review_purpose: Mapped[str] = mapped_column(String(32), default="EVENT_CONTEXTUAL", nullable=False)
    context_digest: Mapped[str] = mapped_column(String(64), nullable=False)
    status: Mapped[str] = mapped_column(String(32), index=True, default="PENDING", nullable=False)
    model_name: Mapped[str | None] = mapped_column(String(128), nullable=True)
    model_version: Mapped[str | None] = mapped_column(String(64), nullable=True)
    prompt_version: Mapped[str | None] = mapped_column(String(32), nullable=True)
    contextual_verdict: Mapped[str | None] = mapped_column(String(32), nullable=True)
    confidence: Mapped[float | None] = mapped_column(Float, nullable=True)
    evidence_references: Mapped[list[dict[str, Any]] | None] = mapped_column(JSONType, nullable=True)
    safety_classification: Mapped[dict[str, Any] | None] = mapped_column(JSONType, nullable=True)
    inference_latency_ms: Mapped[float | None] = mapped_column(Float, nullable=True)
    retry_count: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    next_attempt_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utc_now, nullable=False)
    error_message: Mapped[str | None] = mapped_column(Text, nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utc_now, nullable=False)
    completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)


class BatchJob(Base):
    """Durable logical batch job supporting arbitrary numbers of transcript items."""

    __tablename__ = "batch_jobs"
    __table_args__ = (Index("ix_batch_jobs_status_created", "status", "created_at"),)

    batch_id: Mapped[str] = mapped_column(String(36), primary_key=True, default=gen_uuid)
    status: Mapped[str] = mapped_column(String(32), index=True, default="CREATED", nullable=False)
    source_type: Mapped[str] = mapped_column(String(32), default="API", nullable=False)
    total_received: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    validated_count: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    queued_count: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    processing_count: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    accepted_count: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    duplicate_count: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    rejected_count: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    failed_count: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    retryable_count: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    created_by: Mapped[str] = mapped_column(String(128), default="ingest", nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utc_now, nullable=False)
    finalized_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utc_now, onupdate=utc_now, nullable=False
    )


class BatchItem(Base):
    """Individual transcript item inside a durable BatchJob."""

    __tablename__ = "batch_items"
    __table_args__ = (
        Index("ix_batch_items_batch_index", "batch_id", "item_index"),
        Index("ix_batch_items_batch_status", "batch_id", "status"),
        Index("ix_batch_items_batch_call", "batch_id", "call_id"),
    )

    batch_item_id: Mapped[str] = mapped_column(String(36), primary_key=True, default=gen_uuid)
    batch_id: Mapped[str] = mapped_column(
        String(36), ForeignKey("batch_jobs.batch_id", ondelete="CASCADE"), index=True, nullable=False
    )
    item_index: Mapped[int] = mapped_column(Integer, nullable=False)
    source_line: Mapped[int | None] = mapped_column(Integer, nullable=True)
    event_id: Mapped[str | None] = mapped_column(String(128), index=True, nullable=True)
    call_id: Mapped[str | None] = mapped_column(String(128), index=True, nullable=True)
    status: Mapped[str] = mapped_column(String(32), index=True, default="RECEIVED", nullable=False)
    duplicate: Mapped[bool] = mapped_column(Boolean, default=False, nullable=False)
    retry_count: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    retryable: Mapped[bool] = mapped_column(Boolean, default=False, nullable=False)
    payload: Mapped[dict[str, Any] | None] = mapped_column(JSONType, nullable=True)
    raw_excerpt: Mapped[str | None] = mapped_column(Text, nullable=True)
    error_message: Mapped[str | None] = mapped_column(Text, nullable=True)
    outbox_id: Mapped[str | None] = mapped_column(String(64), nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utc_now, nullable=False)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utc_now, onupdate=utc_now, nullable=False
    )
