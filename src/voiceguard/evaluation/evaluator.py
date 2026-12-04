"""Risk aggregation, policy-snapshot enforcement, LLM evidence verification, and durable audit persistence."""

import time
from datetime import UTC, datetime

from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from voiceguard.config import Settings
from voiceguard.database.models import (
    AuditRun,
    Call,
    ProcessingFailure,
    TranscriptEvent,
    Violation,
)
from voiceguard.detection.engine import (
    DeterministicEvaluationResult,
    TranscriptTurn,
    evaluate_event_deterministically,
)
from voiceguard.llm.ollama_client import LLMReviewResult, OllamaAuditClient
from voiceguard.observability.logging import get_logger
from voiceguard.policies.registry import (
    MissingPolicySnapshotError,
    PolicyBundle,
    PolicyImmutabilityError,
    load_bundle_for_version,
)
from voiceguard.schemas.events import (
    AIStatus,
    AuditStatus,
    DetectionMethod,
    Speaker,
    ViolationSeverity,
    ViolationStatus,
)

logger = get_logger(__name__)

_CALL_STATUS_PRECEDENCE = {
    AuditStatus.VIOLATION_FOUND.value: 5,
    AuditStatus.INCONCLUSIVE.value: 4,
    AuditStatus.NEEDS_REVIEW.value: 3,
    AuditStatus.COMPLIANT.value: 2,
    AuditStatus.PENDING.value: 1,
}


class OutOfOrderEventError(Exception):
    """Raised when an event arrives before its predecessor sequence_number."""


def validate_llm_result(
    llm_result: LLMReviewResult | None,
    transcript_text: str,
    active_policy_ids: set[str],
) -> tuple[LLMReviewResult | None, tuple[int, int, str] | None]:
    """Verify LLM policy ID and evidence quotation against active policy snapshot and transcript.

    Returns (possibly downgraded LLMReviewResult, validated_span_or_None).
    """
    if llm_result is None or llm_result.payload is None:
        return llm_result, None

    payload = llm_result.payload
    if payload.policy_id is not None and payload.policy_id not in active_policy_ids:
        logger.warning(
            "Rejected LLM output referencing unknown policy_id",
            extra={"extra_data": {"policy_id": payload.policy_id}},
        )
        return (
            LLMReviewResult(
                ai_status=AIStatus.INCONCLUSIVE,
                model=llm_result.model,
                prompt_version=llm_result.prompt_version,
                raw_response=llm_result.raw_response,
                error=f"Unknown policy_id '{payload.policy_id}' not in active snapshot",
            ),
            None,
        )

    if llm_result.ai_status == AIStatus.VIOLATION_SUSPECTED and not payload.policy_id:
        logger.warning("Rejected LLM VIOLATION verdict missing policy_id")
        return (
            LLMReviewResult(
                ai_status=AIStatus.INCONCLUSIVE,
                model=llm_result.model,
                prompt_version=llm_result.prompt_version,
                raw_response=llm_result.raw_response,
                error="Missing policy_id for LLM violation suspicion",
            ),
            None,
        )

    validated_span: tuple[int, int, str] | None = None
    if payload.evidence_quote:
        idx = transcript_text.find(payload.evidence_quote)
        if idx == -1:
            logger.warning("Rejected LLM output containing fabricated evidence quote")
            return (
                LLMReviewResult(
                    ai_status=AIStatus.INCONCLUSIVE,
                    model=llm_result.model,
                    prompt_version=llm_result.prompt_version,
                    raw_response=llm_result.raw_response,
                    error="Fabricated evidence_quote not found in source transcript",
                ),
                None,
            )
        validated_span = (idx, idx + len(payload.evidence_quote), payload.evidence_quote)

    return llm_result, validated_span


def aggregate_decision(
    det: DeterministicEvaluationResult,
    llm_result: LLMReviewResult | None,
) -> tuple[AuditStatus, AIStatus]:
    """Combine deterministic and optional LLM results without allowing LLM to confirm violations."""
    if det.status == AuditStatus.VIOLATION_FOUND:
        ai_stat = llm_result.ai_status if llm_result else AIStatus.SKIPPED
        return AuditStatus.VIOLATION_FOUND, ai_stat

    if det.status == AuditStatus.NEEDS_REVIEW:
        if llm_result is None or llm_result.ai_status == AIStatus.DISABLED:
            return AuditStatus.NEEDS_REVIEW, AIStatus.DISABLED
        if llm_result.ai_status in (AIStatus.FAILED, AIStatus.TIMEOUT, AIStatus.INCONCLUSIVE):
            return AuditStatus.INCONCLUSIVE, llm_result.ai_status
        if llm_result.ai_status == AIStatus.VIOLATION_SUSPECTED:
            # LLM suspicions remain NEEDS_REVIEW until human or independent confirmation!
            return AuditStatus.NEEDS_REVIEW, llm_result.ai_status
        if llm_result.ai_status == AIStatus.SAFE:
            if llm_result.payload and llm_result.payload.confidence >= 0.75:
                return AuditStatus.COMPLIANT, AIStatus.SAFE
            return AuditStatus.NEEDS_REVIEW, AIStatus.SAFE
        return AuditStatus.NEEDS_REVIEW, llm_result.ai_status

    # Deterministic COMPLIANT
    if llm_result and llm_result.ai_status == AIStatus.VIOLATION_SUSPECTED:
        return AuditStatus.NEEDS_REVIEW, llm_result.ai_status
    if llm_result and llm_result.ai_status in (
        AIStatus.FAILED,
        AIStatus.TIMEOUT,
        AIStatus.INCONCLUSIVE,
    ):
        return AuditStatus.INCONCLUSIVE, llm_result.ai_status
    return AuditStatus.COMPLIANT, (llm_result.ai_status if llm_result else AIStatus.SKIPPED)


def _compute_call_status(statuses: list[str]) -> str:
    if not statuses:
        return AuditStatus.PENDING.value
    return max(statuses, key=lambda s: _CALL_STATUS_PRECEDENCE.get(s, 0))


def process_transcript_event(
    session: Session,
    event_id: str,
    bundle: PolicyBundle,
    settings: Settings,
    llm_client: OllamaAuditClient | None = None,
) -> AuditRun:
    """Audit a single transcript event idempotently with per-call locking and sequence ordering."""
    started_perf = time.perf_counter()
    started_at = datetime.now(UTC)

    db_event = session.execute(
        select(TranscriptEvent).where(TranscriptEvent.event_id == event_id)
    ).scalar_one_or_none()
    if db_event is None:
        raise ValueError(f"TranscriptEvent '{event_id}' not found in database")

    call_stmt = select(Call).where(Call.call_id == db_event.call_id)
    if session.bind is not None and session.bind.dialect.name == "postgresql":
        call_stmt = call_stmt.with_for_update()
    call = session.execute(call_stmt).scalar_one()

    if call.active_policy_version is None:
        call.active_policy_version = bundle.bundle_version

    pinned_version = call.active_policy_version

    # Idempotency check before loading snapshot
    existing_run = session.execute(
        select(AuditRun).where(
            AuditRun.event_id == db_event.event_id,
            AuditRun.policy_bundle_version == pinned_version,
        )
    ).scalar_one_or_none()
    if existing_run is not None:
        if db_event.processing_status != "PROCESSED":
            db_event.processing_status = "PROCESSED"
            db_event.processed_at = datetime.now(UTC)
            session.commit()
        return existing_run

    expected_seq = call.last_processed_sequence + 1
    if db_event.sequence_number > expected_seq:
        raise OutOfOrderEventError(
            f"Out-of-order event '{db_event.event_id}' for call '{call.call_id}': "
            f"got seq={db_event.sequence_number}, expected seq={expected_seq}"
        )

    try:
        effective_bundle = load_bundle_for_version(session, pinned_version)
    except (MissingPolicySnapshotError, PolicyImmutabilityError) as exc:
        logger.error(
            "Policy snapshot unavailable or corrupted; recording INCONCLUSIVE audit",
            extra={"extra_data": {"call_id": call.call_id, "bundle_version": pinned_version, "error": str(exc)}},
        )
        completed_at = datetime.now(UTC)
        inconclusive_run = AuditRun(
            call_id=db_event.call_id,
            event_id=db_event.event_id,
            policy_bundle_version=pinned_version,
            policy_versions_snapshot={},
            deterministic_status=AuditStatus.INCONCLUSIVE.value,
            ai_status=AIStatus.SKIPPED.value,
            final_status=AuditStatus.INCONCLUSIVE.value,
            latency_ms=round((time.perf_counter() - started_perf) * 1000.0, 3),
            started_at=started_at,
            completed_at=completed_at,
        )
        session.add(inconclusive_run)
        session.add(
            ProcessingFailure(
                event_id=db_event.event_id,
                call_id=db_event.call_id,
                stage="POLICY_SNAPSHOT",
                error_type=type(exc).__name__,
                error_message=str(exc),
                retry_count=0,
                is_dead_letter=False,
                payload={"bundle_version": pinned_version},
            )
        )
        db_event.processing_status = "PROCESSED"
        db_event.processed_at = completed_at
        if db_event.sequence_number > call.last_processed_sequence:
            call.last_processed_sequence = db_event.sequence_number
        session.flush()
        all_run_statuses = list(
            session.execute(select(AuditRun.final_status).where(AuditRun.call_id == call.call_id)).scalars()
        )
        call.status = _compute_call_status(all_run_statuses)
        call.updated_at = completed_at
        session.commit()
        return inconclusive_run

    prior_rows = (
        session.execute(
            select(TranscriptEvent)
            .where(
                TranscriptEvent.call_id == db_event.call_id,
                TranscriptEvent.sequence_number < db_event.sequence_number,
            )
            .order_by(TranscriptEvent.sequence_number.asc())
        )
        .scalars()
        .all()
    )
    history = [
        TranscriptTurn(
            event_id=row.event_id,
            call_id=row.call_id,
            sequence_number=row.sequence_number,
            speaker=Speaker(row.speaker),
            text=row.text,
            timestamp=row.event_timestamp,
            metadata=row.metadata_json or {},
        )
        for row in prior_rows
    ]
    current_turn = TranscriptTurn(
        event_id=db_event.event_id,
        call_id=db_event.call_id,
        sequence_number=db_event.sequence_number,
        speaker=Speaker(db_event.speaker),
        text=db_event.text,
        timestamp=db_event.event_timestamp,
        metadata=db_event.metadata_json or {},
    )

    det_result = evaluate_event_deterministically(current_turn, history, effective_bundle)

    llm_result: LLMReviewResult | None = None
    validated_llm_span: tuple[int, int, str] | None = None
    if det_result.needs_ai_review and settings.ai_enabled:
        client = llm_client or OllamaAuditClient(settings)
        flagged_ids = sorted({f.policy_id for f in det_result.findings})
        raw_llm = client.evaluate_ambiguous_turn(
            speaker=current_turn.speaker.value,
            text=current_turn.text,
            flagged_policies=flagged_ids,
        )
        llm_result, validated_llm_span = validate_llm_result(
            raw_llm, current_turn.text, set(det_result.policy_versions.keys())
        )
    elif not settings.ai_enabled:
        llm_result = LLMReviewResult(
            ai_status=AIStatus.DISABLED,
            model=None,
            prompt_version=settings.ai_prompt_version,
        )
    else:
        llm_result = LLMReviewResult(
            ai_status=AIStatus.SKIPPED,
            model=None,
            prompt_version=settings.ai_prompt_version,
        )

    final_status, ai_status = aggregate_decision(det_result, llm_result)
    completed_at = datetime.now(UTC)
    latency_ms = round((time.perf_counter() - started_perf) * 1000.0, 3)

    audit_run = AuditRun(
        call_id=db_event.call_id,
        event_id=db_event.event_id,
        policy_bundle_version=effective_bundle.bundle_version,
        policy_versions_snapshot=det_result.policy_versions,
        deterministic_status=det_result.status.value,
        ai_status=ai_status.value,
        ai_model=llm_result.model if llm_result else None,
        ai_prompt_version=llm_result.prompt_version if llm_result else None,
        ai_raw_response=llm_result.raw_response if llm_result else None,
        final_status=final_status.value,
        latency_ms=latency_ms,
        started_at=started_at,
        completed_at=completed_at,
    )
    session.add(audit_run)
    session.flush()

    # Deterministic findings keep their deterministic status (LLM NEVER upgrades NEEDS_REVIEW -> CONFIRMED)
    for finding in det_result.findings:
        session.add(
            Violation(
                audit_run_id=audit_run.audit_run_id,
                call_id=finding.call_id,
                event_id=finding.event_id,
                policy_id=finding.policy_id,
                policy_version=finding.policy_version,
                rule_id=finding.rule_id,
                severity=finding.severity.value,
                status=finding.status.value,
                detection_method=finding.detection_method.value,
                speaker=finding.speaker.value,
                evidence_text=finding.evidence_text,
                start_offset=finding.start_offset,
                end_offset=finding.end_offset,
                event_timestamp=finding.event_timestamp,
                rationale=finding.rationale,
            )
        )

    # AI-only suspicion stored strictly as NEEDS_REVIEW recommendation with verified policy ID and span
    if (
        llm_result is not None
        and llm_result.ai_status == AIStatus.VIOLATION_SUSPECTED
        and not det_result.findings
        and llm_result.payload is not None
        and llm_result.payload.policy_id in det_result.policy_versions
    ):
        pol_id = llm_result.payload.policy_id
        pol_ver = det_result.policy_versions[pol_id]
        if validated_llm_span is not None:
            start_off, end_off, ev_text = validated_llm_span
        else:
            start_off, end_off, ev_text = 0, len(current_turn.text), current_turn.text
        session.add(
            Violation(
                audit_run_id=audit_run.audit_run_id,
                call_id=current_turn.call_id,
                event_id=current_turn.event_id,
                policy_id=pol_id,
                policy_version=pol_ver,
                rule_id="LLM_CONTEXTUAL_REVIEW",
                severity=ViolationSeverity.HIGH.value,
                status=ViolationStatus.NEEDS_REVIEW.value,
                detection_method=DetectionMethod.LLM_CONTEXTUAL.value,
                speaker=current_turn.speaker.value,
                evidence_text=ev_text,
                start_offset=start_off,
                end_offset=end_off,
                event_timestamp=current_turn.timestamp,
                rationale=llm_result.payload.rationale,
            )
        )

    db_event.processing_status = "PROCESSED"
    db_event.processed_at = completed_at
    if db_event.sequence_number > call.last_processed_sequence:
        call.last_processed_sequence = db_event.sequence_number

    all_run_statuses = list(
        session.execute(select(AuditRun.final_status).where(AuditRun.call_id == call.call_id)).scalars()
    )
    call.status = _compute_call_status(all_run_statuses)
    call.updated_at = completed_at

    try:
        session.commit()
    except IntegrityError:
        session.rollback()
        existing_run = session.execute(
            select(AuditRun).where(
                AuditRun.event_id == db_event.event_id,
                AuditRun.policy_bundle_version == effective_bundle.bundle_version,
            )
        ).scalar_one()
        return existing_run

    logger.info(
        "Completed audit run for transcript event",
        extra={
            "extra_data": {
                "audit_run_id": audit_run.audit_run_id,
                "call_id": call.call_id,
                "event_id": db_event.event_id,
                "sequence_number": db_event.sequence_number,
                "final_status": audit_run.final_status,
                "policy_bundle_version": audit_run.policy_bundle_version,
                "latency_ms": audit_run.latency_ms,
            }
        },
    )
    return audit_run
