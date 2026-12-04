"""Pydantic schemas for transcript ingestion, audit results, policies, and future ASR integration."""

from datetime import UTC, datetime
from enum import StrEnum
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, field_validator


class Speaker(StrEnum):
    AGENT = "agent"
    CUSTOMER = "customer"


class AuditStatus(StrEnum):
    PENDING = "PENDING"
    COMPLIANT = "COMPLIANT"
    VIOLATION_FOUND = "VIOLATION_FOUND"
    NEEDS_REVIEW = "NEEDS_REVIEW"
    INCONCLUSIVE = "INCONCLUSIVE"


class ViolationSeverity(StrEnum):
    CRITICAL = "CRITICAL"
    HIGH = "HIGH"
    MEDIUM = "MEDIUM"
    LOW = "LOW"


class ViolationStatus(StrEnum):
    CONFIRMED = "CONFIRMED"
    NEEDS_REVIEW = "NEEDS_REVIEW"


class DetectionMethod(StrEnum):
    DETERMINISTIC_REGEX = "DETERMINISTIC_REGEX"
    DETERMINISTIC_CONTEXTUAL = "DETERMINISTIC_CONTEXTUAL"
    CONVERSATION_RULE = "CONVERSATION_RULE"
    LLM_CONTEXTUAL = "LLM_CONTEXTUAL"


class AIStatus(StrEnum):
    DISABLED = "DISABLED"
    SKIPPED = "SKIPPED"
    SAFE = "SAFE"
    VIOLATION_SUSPECTED = "VIOLATION_SUSPECTED"
    NEEDS_REVIEW = "NEEDS_REVIEW"
    INCONCLUSIVE = "INCONCLUSIVE"
    FAILED = "FAILED"
    TIMEOUT = "TIMEOUT"


class TranscriptEventIn(BaseModel):
    """Validated incoming transcript event."""

    model_config = ConfigDict(extra="forbid")

    event_id: str = Field(..., min_length=1, max_length=128)
    call_id: str = Field(..., min_length=1, max_length=128)
    agent_id: str = Field(..., min_length=1, max_length=128)
    timestamp: datetime
    sequence_number: int = Field(..., ge=1)
    speaker: Speaker
    text: str = Field(..., min_length=1, max_length=20000)
    metadata: dict[str, Any] = Field(default_factory=dict)

    @field_validator("event_id", "call_id", "agent_id")
    @classmethod
    def strip_non_empty(cls, value: str) -> str:
        cleaned = value.strip()
        if not cleaned:
            raise ValueError("Identifier cannot be blank or whitespace-only")
        return cleaned

    @field_validator("text")
    @classmethod
    def normalize_text(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("Transcript text cannot be blank")
        return value

    @field_validator("timestamp")
    @classmethod
    def ensure_utc(cls, value: datetime) -> datetime:
        if value.tzinfo is None:
            return value.replace(tzinfo=UTC)
        return value.astimezone(UTC)


class TranscriptEventBatchIn(BaseModel):
    """Partial-success batch ingestion payload accepting heterogeneous items for per-item outcomes."""

    model_config = ConfigDict(extra="forbid")
    events: list[dict[str, Any]] = Field(..., min_length=1, max_length=500)


class TranscriptEventAck(BaseModel):
    """Acknowledgement returned upon durable event intake."""

    event_id: str
    call_id: str
    sequence_number: int
    status: str
    duplicate: bool = False
    outbox_id: str | None = None


class BatchItemResult(BaseModel):
    """Per-item outcome for partial-success batch ingestion."""

    index: int
    event_id: str | None = None
    call_id: str | None = None
    sequence_number: int | None = None
    status: str  # ACCEPTED | DUPLICATE | REJECTED
    duplicate: bool = False
    outbox_id: str | None = None
    error: str | None = None


class BatchIngestionResponse(BaseModel):
    """Partial-success batch ingestion summary accurately reflecting committed vs rejected items."""

    total: int
    accepted: int
    duplicates: int
    rejected: int
    results: list[BatchItemResult]


class AudioSegmentMetadata(BaseModel):
    """Interface placeholder for future audio ASR transcription adapters.

    NOTE: Raw audio transcription is NOT implemented in this prototype; this model defines
    the typed boundary where an ASR service (e.g., Whisper) would emit TranscriptEventIn records.
    """

    call_id: str
    agent_id: str
    audio_uri: str
    start_ms: int = Field(..., ge=0)
    end_ms: int = Field(..., gt=0)
    sample_rate_hz: int = Field(default=16000, gt=0)
    asr_engine: str = "unimplemented-asr-interface"


class ViolationOut(BaseModel):
    violation_id: str
    audit_run_id: str
    policy_id: str
    policy_version: str
    rule_id: str
    call_id: str
    event_id: str
    severity: ViolationSeverity
    status: ViolationStatus
    detection_method: DetectionMethod
    speaker: Speaker
    evidence_text: str
    start_offset: int
    end_offset: int
    event_timestamp: datetime
    rationale: str
    created_at: datetime


class AuditRunOut(BaseModel):
    audit_run_id: str
    call_id: str
    event_id: str
    policy_bundle_version: str
    policy_versions_snapshot: dict[str, str]
    deterministic_status: AuditStatus
    ai_status: AIStatus
    ai_model: str | None = None
    ai_prompt_version: str | None = None
    final_status: AuditStatus
    latency_ms: float | None = None
    started_at: datetime
    completed_at: datetime | None = None


class CallSummaryOut(BaseModel):
    call_id: str
    agent_id: str
    status: AuditStatus
    last_processed_sequence: int
    active_policy_version: str | None = None
    event_count: int
    violation_count: int
    created_at: datetime
    updated_at: datetime


class CallAuditDetailOut(BaseModel):
    call: CallSummaryOut
    audit_runs: list[AuditRunOut]
    violations: list[ViolationOut]


class PolicySummaryOut(BaseModel):
    policy_id: str
    name: str
    description: str
    severity: ViolationSeverity
    applicable_speaker: str
    detection_method: DetectionMethod
    version: str
    source_provenance: str
    enabled: bool
    approved_by_yubi: bool
    rule_count: int


class PoliciesResponseOut(BaseModel):
    bundle_version: str
    provenance: str
    policies: list[PolicySummaryOut]


class MetricsOut(BaseModel):
    total_calls: int
    total_events: int
    events_processed: int
    events_pending: int
    events_dlq: int
    outbox_pending: int
    outbox_retry_pending: int = 0
    outbox_published: int
    outbox_failed: int
    total_audit_runs: int
    total_violations: int
    confirmed_violations: int
    needs_review_findings: int
    processing_failures: int
    calls_by_status: dict[str, int]
    audit_runs_by_status: dict[str, int] = Field(default_factory=dict)
