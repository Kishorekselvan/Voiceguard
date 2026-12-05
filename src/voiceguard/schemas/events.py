"""Pydantic schemas for transcript ingestion, trusted workflow events, audit results, and policies."""

import json
from datetime import UTC, datetime
from enum import StrEnum
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

MAX_METADATA_BYTES = 4096
MAX_METADATA_DEPTH = 4
MAX_METADATA_COLLECTION_LEN = 25

FORBIDDEN_UNTRUSTED_METADATA_KEYS = frozenset(
    {
        "verification_status",
        "kyc_status",
        "verification_session_id",
        "verification_generation",
        "verification_expires_at",
        "verified",
        "handover_completed",
        "handover_initiated",
        "handover_accepted",
        "handover_failed",
        "agent_transfer_authorized",
    }
)

ALLOWED_TRANSCRIPT_METADATA_KEYS = frozenset(
    {
        "channel",
        "source",
        "lang",
        "benchmark",
        "dataset",
        "raw_tag",
        "mapped_policies",
        "audio_segment",
        "extensions",
    }
)


class Speaker(StrEnum):
    AGENT = "agent"
    CUSTOMER = "customer"


class AuditStatus(StrEnum):
    PENDING = "PENDING"
    COMPLIANT = "COMPLIANT"
    NON_COMPLIANT = "NON_COMPLIANT"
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
    INCONCLUSIVE = "INCONCLUSIVE"
    RESOLVED_COMPLIANT = "RESOLVED_COMPLIANT"
    RESOLVED_NON_COMPLIANT = "RESOLVED_NON_COMPLIANT"


class DetectionMethod(StrEnum):
    DETERMINISTIC_REGEX = "DETERMINISTIC_REGEX"
    DETERMINISTIC_CONTEXTUAL = "DETERMINISTIC_CONTEXTUAL"
    CONVERSATION_RULE = "CONVERSATION_RULE"
    LLM_CONTEXTUAL = "LLM_CONTEXTUAL"


class AIStatus(StrEnum):
    PENDING = "PENDING"
    DISABLED = "DISABLED"
    SKIPPED = "SKIPPED"
    SAFE = "SAFE"
    VIOLATION_SUSPECTED = "VIOLATION_SUSPECTED"
    NEEDS_REVIEW = "NEEDS_REVIEW"
    INCONCLUSIVE = "INCONCLUSIVE"
    FAILED = "FAILED"
    TIMEOUT = "TIMEOUT"


class WorkflowEventType(StrEnum):
    VERIFICATION_CHALLENGE = "VERIFICATION_CHALLENGE"
    VERIFICATION_CONFIRMED = "VERIFICATION_CONFIRMED"
    VERIFICATION_FAILED = "VERIFICATION_FAILED"
    VERIFICATION_EXPIRED = "VERIFICATION_EXPIRED"
    HANDOVER_REQUESTED = "HANDOVER_REQUESTED"
    HANDOVER_INITIATED = "HANDOVER_INITIATED"
    HANDOVER_ACCEPTED = "HANDOVER_ACCEPTED"
    HANDOVER_COMPLETED = "HANDOVER_COMPLETED"
    HANDOVER_FAILED = "HANDOVER_FAILED"
    AGENT_TRANSFER = "AGENT_TRANSFER"


def _inspect_metadata_structure(obj: Any, depth: int = 1) -> None:
    if depth > MAX_METADATA_DEPTH:
        raise ValueError(f"Metadata nesting depth exceeds maximum of {MAX_METADATA_DEPTH}")
    if isinstance(obj, dict):
        if len(obj) > MAX_METADATA_COLLECTION_LEN:
            raise ValueError(f"Metadata object length exceeds maximum of {MAX_METADATA_COLLECTION_LEN}")
        for k, v in obj.items():
            if not isinstance(k, str):
                raise ValueError("Metadata keys must be strings")
            if k.strip().lower() in FORBIDDEN_UNTRUSTED_METADATA_KEYS:
                raise ValueError(
                    f"Untrusted transcript metadata cannot specify workflow control field '{k}'; "
                    "use authenticated workflow-events endpoint instead."
                )
            _inspect_metadata_structure(v, depth + 1)
    elif isinstance(obj, list):
        if len(obj) > MAX_METADATA_COLLECTION_LEN:
            raise ValueError(f"Metadata array length exceeds maximum of {MAX_METADATA_COLLECTION_LEN}")
        for item in obj:
            _inspect_metadata_structure(item, depth + 1)
    elif not isinstance(obj, (str, int, float, bool, type(None))):
        raise ValueError(f"Unsupported metadata value type: {type(obj).__name__}")


def _validate_transcript_metadata(value: dict[str, Any]) -> dict[str, Any]:
    if not isinstance(value, dict):
        raise ValueError("Metadata must be a JSON object")
    for k in value:
        if not isinstance(k, str):
            raise ValueError("Metadata keys must be strings")
        lower_k = k.strip().lower()
        if lower_k in FORBIDDEN_UNTRUSTED_METADATA_KEYS:
            raise ValueError(
                f"Untrusted transcript metadata cannot specify workflow control field '{k}'; "
                "use authenticated workflow-events endpoint instead."
            )
        if k not in ALLOWED_TRANSCRIPT_METADATA_KEYS:
            raise ValueError(f"Unsupported metadata key '{k}'. Custom fields must be placed under 'extensions'.")
    _inspect_metadata_structure(value, depth=1)
    encoded_len = len(json.dumps(value, separators=(",", ":"), ensure_ascii=False).encode("utf-8"))
    if encoded_len > MAX_METADATA_BYTES:
        raise ValueError(f"Metadata payload ({encoded_len} bytes) exceeds {MAX_METADATA_BYTES} bytes limit")
    return value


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

    @field_validator("metadata")
    @classmethod
    def validate_metadata(cls, value: dict[str, Any]) -> dict[str, Any]:
        return _validate_transcript_metadata(value)


class TranscriptEventBatchIn(BaseModel):
    """Partial-success batch ingestion payload accepting an arbitrary number of items."""

    model_config = ConfigDict(extra="forbid")
    events: list[dict[str, Any]] = Field(..., min_length=1)


class TranscriptEventAck(BaseModel):
    """Acknowledgement returned upon durable event intake."""

    event_id: str
    call_id: str
    sequence_number: int
    status: str
    duplicate: bool = False
    outbox_id: str | None = None


class WorkflowEventIn(BaseModel):
    """Authenticated workflow-engine event for verification, handover, and agent transfer transitions."""

    model_config = ConfigDict(extra="forbid")

    external_event_id: str = Field(..., min_length=1, max_length=128)
    event_type: WorkflowEventType
    actor_id: str = Field(..., min_length=1, max_length=128)
    provenance: str = Field(..., min_length=1, max_length=128)
    occurred_at: datetime = Field(default_factory=lambda: datetime.now(UTC))
    verification_session_id: str | None = Field(default=None, max_length=128)
    verification_generation: int | None = Field(default=None, ge=1)
    permitted_actions: list[str] = Field(default_factory=lambda: ["account_disclosure"], max_length=10)
    expires_at: datetime | None = None
    target_agent_id: str | None = Field(default=None, max_length=128)
    details: dict[str, Any] = Field(default_factory=dict)

    @field_validator("external_event_id", "actor_id", "provenance")
    @classmethod
    def strip_required(cls, value: str) -> str:
        cleaned = value.strip()
        if not cleaned:
            raise ValueError("Workflow field cannot be blank")
        return cleaned

    @field_validator("occurred_at", "expires_at")
    @classmethod
    def ensure_utc_ts(cls, value: datetime | None) -> datetime | None:
        if value is None:
            return None
        if value.tzinfo is None:
            return value.replace(tzinfo=UTC)
        return value.astimezone(UTC)

    @field_validator("details")
    @classmethod
    def bound_details(cls, value: dict[str, Any]) -> dict[str, Any]:
        _inspect_metadata_structure(value, depth=1)
        encoded = len(json.dumps(value, separators=(",", ":"), ensure_ascii=False).encode("utf-8"))
        if encoded > MAX_METADATA_BYTES:
            raise ValueError("Workflow event details exceed size limit")
        return value


class WorkflowEventAck(BaseModel):
    workflow_event_id: str
    external_event_id: str
    call_id: str
    event_type: WorkflowEventType
    verification_session_id: str | None = None
    verification_generation: int | None = None
    duplicate: bool = False


class ReviewResolutionIn(BaseModel):
    """Explicit auditable reviewer resolution requiring explicit finding selection."""

    model_config = ConfigDict(extra="forbid")

    outcome: ViolationStatus
    rationale: str = Field(..., min_length=3, max_length=1000)
    violation_id: str | None = Field(default=None, min_length=1, max_length=64)
    violation_ids: list[str] | None = Field(default=None, min_length=1, max_length=100)

    @field_validator("outcome")
    @classmethod
    def validate_resolution_outcome(cls, value: ViolationStatus) -> ViolationStatus:
        if value not in (ViolationStatus.RESOLVED_COMPLIANT, ViolationStatus.RESOLVED_NON_COMPLIANT):
            raise ValueError("Resolution outcome must be RESOLVED_COMPLIANT or RESOLVED_NON_COMPLIANT")
        return value

    @model_validator(mode="after")
    def validate_explicit_selection(self) -> "ReviewResolutionIn":
        if self.violation_id is not None and self.violation_ids is not None:
            raise ValueError("Specify either violation_id or violation_ids, not both.")
        if self.violation_id is None and self.violation_ids is None:
            raise ValueError("Explicit finding selection required: provide violation_id or violation_ids.")
        if self.violation_id is not None:
            cleaned = self.violation_id.strip()
            if not cleaned:
                raise ValueError("violation_id cannot be blank or whitespace-only.")
            self.violation_id = cleaned
        if self.violation_ids is not None:
            if len(self.violation_ids) == 0:
                raise ValueError("violation_ids cannot be empty.")
            cleaned_list = [vid.strip() for vid in self.violation_ids]
            if any(not vid for vid in cleaned_list):
                raise ValueError("violation_ids cannot contain blank entries.")
            if len(cleaned_list) != len(set(cleaned_list)):
                raise ValueError("Duplicate violation_ids are not allowed.")
            self.violation_ids = cleaned_list
        return self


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
    ai_guard_status: str | None = None
    ai_context_truncated: bool = False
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


class AIReviewTaskOut(BaseModel):
    ai_task_id: str
    call_id: str
    audit_run_id: str
    event_id: str
    policy_bundle_version: str
    policy_ids: list[str]
    review_purpose: str
    status: str
    model_name: str | None = None
    prompt_version: str | None = None
    contextual_verdict: str | None = None
    confidence: float | None = None
    evidence_references: list[dict[str, Any]] | None = None
    safety_classification: dict[str, Any] | None = None
    inference_latency_ms: float | None = None
    retry_count: int = 0
    error_message: str | None = None
    created_at: datetime
    completed_at: datetime | None = None


class MaskedTranscriptTurnOut(BaseModel):
    event_id: str
    sequence_number: int
    speaker: Speaker
    masked_text: str
    timestamp: datetime


class CallAuditDetailOut(BaseModel):
    call: CallSummaryOut
    audit_runs: list[AuditRunOut]
    violations: list[ViolationOut]
    timeline: list[MaskedTranscriptTurnOut] = Field(default_factory=list)
    ai_reviews: list[AIReviewTaskOut] = Field(default_factory=list)
    review_history: list[dict[str, Any]] = Field(default_factory=list)


class PaginatedCallsOut(BaseModel):
    total: int
    limit: int
    offset: int
    items: list[CallSummaryOut]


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
    ai_pending_evaluations: int = 0
    ai_completed_evaluations: int = 0
    ai_failed_evaluations: int = 0
    ai_avg_latency_ms: float = 0.0
    policy_violation_counts: dict[str, int] = Field(default_factory=dict)
    audit_completion_pct: float = 100.0


class BatchStatus(StrEnum):
    CREATED = "CREATED"
    RECEIVING = "RECEIVING"
    READY = "READY"
    QUEUED = "QUEUED"
    PROCESSING = "PROCESSING"
    COMPLETED = "COMPLETED"
    COMPLETED_WITH_ERRORS = "COMPLETED_WITH_ERRORS"
    FAILED = "FAILED"
    CANCELLED = "CANCELLED"


class BatchItemStatus(StrEnum):
    RECEIVED = "RECEIVED"
    VALIDATING = "VALIDATING"
    VALIDATED = "VALIDATED"
    QUEUED = "QUEUED"
    INGESTING = "INGESTING"
    ACCEPTED = "ACCEPTED"
    NEEDS_REVIEW = "NEEDS_REVIEW"
    REJECTED = "REJECTED"
    RETRY_PENDING = "RETRY_PENDING"
    FAILED = "FAILED"


class BatchCreateOut(BaseModel):
    batch_id: str
    status: BatchStatus
    source_type: str
    created_at: datetime


class BatchItemAddOut(BaseModel):
    batch_item_id: str
    batch_id: str
    item_index: int
    source_line: int | None = None
    event_id: str | None = None
    call_id: str | None = None
    status: BatchItemStatus
    duplicate: bool = False
    error_message: str | None = None


class BatchBulkImportOut(BaseModel):
    batch_id: str
    lines_processed: int
    validated: int
    duplicates: int
    rejected: int
    total_received: int
    sample_errors: list[dict[str, Any]] = Field(default_factory=list)


class BatchStatusOut(BaseModel):
    batch_id: str
    status: BatchStatus
    source_type: str
    total_received: int
    validated_count: int
    queued_count: int
    processing_count: int
    accepted_count: int
    duplicate_count: int
    rejected_count: int
    failed_count: int
    retryable_count: int
    progress_pct: float
    created_at: datetime
    finalized_at: datetime | None = None
    completed_at: datetime | None = None
    updated_at: datetime


class BatchItemOut(BaseModel):
    batch_item_id: str
    batch_id: str
    item_index: int
    source_line: int | None = None
    event_id: str | None = None
    call_id: str | None = None
    status: BatchItemStatus
    duplicate: bool
    retry_count: int
    retryable: bool
    text_preview: str | None = None
    error_message: str | None = None
    outbox_id: str | None = None
    created_at: datetime
    updated_at: datetime


class PaginatedBatchItemsOut(BaseModel):
    batch_id: str
    limit: int
    after_index: int
    next_after_index: int | None = None
    has_more: bool
    items: list[BatchItemOut]


class BatchRetryOut(BaseModel):
    batch_id: str
    retried_count: int
    status: BatchStatus
