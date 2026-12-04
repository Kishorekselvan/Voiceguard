"""Risk aggregation, lock-free LLM execution, optimistic concurrency, and durable audit outbox."""

import time
from datetime import UTC, datetime

from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from voiceguard.config import Settings
from voiceguard.database.models import (
    AIReviewTask,
    AuditResultOutbox,
    AuditRun,
    Call,
    ProcessingFailure,
    TranscriptEvent,
    Violation,
    WorkflowEvent,
)
from voiceguard.detection.engine import (
    DeterministicEvaluationResult,
    TranscriptTurn,
    TrustedWorkflowEvent,
    evaluate_event_deterministically,
)
from voiceguard.llm.context_builder import BuiltConversationContext, build_conversation_context
from voiceguard.llm.groq_client import GroqAuditClient, LLMReviewResult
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
    WorkflowEventType,
)

logger = get_logger(__name__)

_CALL_STATUS_PRECEDENCE = {
    AuditStatus.NON_COMPLIANT.value: 5,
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
    evaluated_policy_ids: set[str],
    policy_evidence_map: dict[str, list[str]] | None = None,
    context: BuiltConversationContext | None = None,
) -> tuple[LLMReviewResult | None, tuple[int, int, str] | None]:
    """Verify LLM policy ID, evidence_items/quote, and non-truncated context against source events."""
    if llm_result is None or llm_result.payload is None:
        return llm_result, None

    payload = llm_result.payload
    if llm_result.context_truncated and llm_result.ai_status in (AIStatus.SAFE, AIStatus.INCONCLUSIVE):
        return (
            LLMReviewResult(
                ai_status=AIStatus.INCONCLUSIVE,
                model=llm_result.model,
                prompt_version=llm_result.prompt_version,
                raw_response=llm_result.raw_response,
                guard_status=llm_result.guard_status,
                context_truncated=True,
                error="Truncated transcript context cannot clear findings",
            ),
            None,
        )

    if payload.policy_id is not None and payload.policy_id not in evaluated_policy_ids:
        logger.warning(
            "Rejected LLM output referencing policy outside evaluated scope",
            extra={"extra_data": {"policy_id": payload.policy_id}},
        )
        return (
            LLMReviewResult(
                ai_status=AIStatus.INCONCLUSIVE,
                model=llm_result.model,
                prompt_version=llm_result.prompt_version,
                raw_response=llm_result.raw_response,
                guard_status=llm_result.guard_status,
                context_truncated=llm_result.context_truncated,
                error=f"Policy '{payload.policy_id}' is not in evaluated policy set",
            ),
            None,
        )

    if llm_result.ai_status == AIStatus.VIOLATION_SUSPECTED:
        if not payload.policy_id:
            return (
                LLMReviewResult(
                    ai_status=AIStatus.INCONCLUSIVE,
                    model=llm_result.model,
                    prompt_version=llm_result.prompt_version,
                    raw_response=llm_result.raw_response,
                    guard_status=llm_result.guard_status,
                    context_truncated=llm_result.context_truncated,
                    error="Missing policy_id for LLM violation suspicion",
                ),
                None,
            )
        if not payload.evidence_quote or not payload.evidence_quote.strip():
            return (
                LLMReviewResult(
                    ai_status=AIStatus.INCONCLUSIVE,
                    model=llm_result.model,
                    prompt_version=llm_result.prompt_version,
                    raw_response=llm_result.raw_response,
                    guard_status=llm_result.guard_status,
                    context_truncated=llm_result.context_truncated,
                    error="Missing required evidence_quote for LLM violation finding",
                ),
                None,
            )

    validated_span: tuple[int, int, str] | None = None
    if payload.evidence_items:
        allowed_ids = set(context.source_event_ids) if context else set()
        turn_map = {t.event_id: t for t in context.turns} if context else {}
        for item in payload.evidence_items:
            if context and item.event_id not in allowed_ids:
                return (
                    LLMReviewResult(
                        ai_status=AIStatus.INCONCLUSIVE,
                        model=llm_result.model,
                        prompt_version=llm_result.prompt_version,
                        raw_response=llm_result.raw_response,
                        guard_status=llm_result.guard_status,
                        context_truncated=llm_result.context_truncated,
                        error=f"Evidence item references event_id '{item.event_id}' outside supplied context",
                    ),
                    None,
                )
            src_turn = turn_map.get(item.event_id)
            if src_turn is not None:
                in_orig = item.evidence_quote in src_turn.original_text
                in_masked = item.evidence_quote in src_turn.masked_text
                if not in_orig and not in_masked:
                    return (
                        LLMReviewResult(
                            ai_status=AIStatus.INCONCLUSIVE,
                            model=llm_result.model,
                            prompt_version=llm_result.prompt_version,
                            raw_response=llm_result.raw_response,
                            guard_status=llm_result.guard_status,
                            context_truncated=llm_result.context_truncated,
                            error="Evidence item quote not found in source event or redaction mapping",
                        ),
                        None,
                    )
            if validated_span is None:
                idx = transcript_text.find(item.evidence_quote)
                if idx != -1:
                    validated_span = (idx, idx + len(item.evidence_quote), item.evidence_quote)
                elif src_turn is not None:
                    end_pos = min(len(src_turn.original_text), len(item.evidence_quote))
                    validated_span = (0, end_pos, item.evidence_quote)

    if payload.evidence_quote:
        idx = transcript_text.find(payload.evidence_quote)
        in_context = False
        if idx == -1 and context is not None:
            for t in context.turns:
                if payload.evidence_quote in t.original_text or payload.evidence_quote in t.masked_text:
                    in_context = True
                    break
        if idx == -1 and not in_context:
            logger.warning("Rejected LLM output containing fabricated or cross-event evidence quote")
            return (
                LLMReviewResult(
                    ai_status=AIStatus.INCONCLUSIVE,
                    model=llm_result.model,
                    prompt_version=llm_result.prompt_version,
                    raw_response=llm_result.raw_response,
                    guard_status=llm_result.guard_status,
                    context_truncated=llm_result.context_truncated,
                    error="Evidence quote not found verbatim in source event",
                ),
                None,
            )
        if idx != -1:
            validated_span = (idx, idx + len(payload.evidence_quote), payload.evidence_quote)
        elif validated_span is None:
            validated_span = (0, len(payload.evidence_quote), payload.evidence_quote)

    if (
        policy_evidence_map
        and payload.policy_id
        and payload.policy_id in policy_evidence_map
        and payload.evidence_quote
    ):
        expected_quotes = policy_evidence_map[payload.policy_id]
        q_lower = payload.evidence_quote.strip().lower()
        if expected_quotes and not any(
            (ev.lower() in q_lower or q_lower in ev.lower()) for ev in expected_quotes if ev.strip()
        ):
            logger.warning(
                "Rejected LLM output where evidence_quote does not match policy_id findings",
                extra={"extra_data": {"policy_id": payload.policy_id}},
            )
            return (
                LLMReviewResult(
                    ai_status=AIStatus.INCONCLUSIVE,
                    model=llm_result.model,
                    prompt_version=llm_result.prompt_version,
                    raw_response=llm_result.raw_response,
                    guard_status=llm_result.guard_status,
                    context_truncated=llm_result.context_truncated,
                    error=f"Evidence quote does not correspond to policy '{payload.policy_id}'",
                ),
                None,
            )

    return llm_result, validated_span


def aggregate_decision(
    det: DeterministicEvaluationResult,
    llm_result: LLMReviewResult | None,
    guard_enabled: bool = False,
    ai_required: bool = True,
) -> tuple[AuditStatus, AIStatus]:
    """Authoritative deterministic aggregation: LLM/Guard never override or clear deterministic findings."""
    ai_stat = llm_result.ai_status if llm_result else AIStatus.SKIPPED
    guard_stat = llm_result.guard_status if llm_result else None

    # 1. Confirmed deterministic violations are always NON_COMPLIANT regardless of LLM/Guard
    if det.status == AuditStatus.NON_COMPLIANT:
        return AuditStatus.NON_COMPLIANT, ai_stat

    # 2. Ambiguous deterministic NEEDS_REVIEW can NEVER be cleared to COMPLIANT by LLM SAFE!
    if det.status == AuditStatus.NEEDS_REVIEW:
        if ai_stat == AIStatus.PENDING:
            return AuditStatus.PENDING, AIStatus.PENDING
        if llm_result is None or ai_stat == AIStatus.DISABLED:
            return AuditStatus.NEEDS_REVIEW, AIStatus.DISABLED
        if ai_required and ai_stat in (AIStatus.FAILED, AIStatus.TIMEOUT, AIStatus.INCONCLUSIVE):
            return AuditStatus.INCONCLUSIVE, ai_stat
        if ai_required and guard_enabled and guard_stat in ("FAILED", "TIMEOUT", "INCONCLUSIVE"):
            return AuditStatus.INCONCLUSIVE, ai_stat
        return AuditStatus.NEEDS_REVIEW, ai_stat

    # 3. Deterministic COMPLIANT
    if ai_stat == AIStatus.PENDING:
        return AuditStatus.PENDING, AIStatus.PENDING
    if guard_enabled:
        if guard_stat == "UNSAFE":
            return AuditStatus.NEEDS_REVIEW, ai_stat
        if ai_required and guard_stat in ("FAILED", "TIMEOUT", "INCONCLUSIVE"):
            return AuditStatus.INCONCLUSIVE, ai_stat

    if llm_result and ai_stat in (AIStatus.VIOLATION_SUSPECTED, AIStatus.NEEDS_REVIEW):
        return AuditStatus.NEEDS_REVIEW, ai_stat
    if ai_required and llm_result and ai_stat in (AIStatus.FAILED, AIStatus.TIMEOUT, AIStatus.INCONCLUSIVE):
        return AuditStatus.INCONCLUSIVE, ai_stat
    return AuditStatus.COMPLIANT, ai_stat


def _compute_call_status(statuses: list[str]) -> str:
    if not statuses:
        return AuditStatus.PENDING.value
    return max(statuses, key=lambda s: _CALL_STATUS_PRECEDENCE.get(s, 0))


def _load_trusted_workflow_events(session: Session, call_id: str) -> list[TrustedWorkflowEvent]:
    rows = (
        session.execute(
            select(WorkflowEvent)
            .where(WorkflowEvent.call_id == call_id)
            .order_by(WorkflowEvent.occurred_at.asc(), WorkflowEvent.created_at.asc())
        )
        .scalars()
        .all()
    )
    return [
        TrustedWorkflowEvent(
            external_event_id=r.external_event_id,
            call_id=r.call_id,
            event_type=WorkflowEventType(r.event_type),
            actor_role=r.actor_role,
            actor_id=r.actor_id,
            provenance=r.provenance,
            occurred_at=r.occurred_at,
            verification_session_id=r.verification_session_id,
            verification_generation=r.verification_generation,
            permitted_actions=tuple(r.permitted_actions or ["account_disclosure"]),
            expires_at=r.expires_at,
            target_agent_id=(r.payload or {}).get("target_agent_id"),
        )
        for r in rows
    ]


def _enqueue_audit_result_outbox(session: Session, audit_run: AuditRun, settings: Settings) -> None:
    """Persist durable AuditResultOutbox record in the same DB transaction as AuditRun."""
    idem_key = f"{audit_run.audit_run_id}:{audit_run.policy_bundle_version}"
    existing = session.execute(
        select(AuditResultOutbox).where(AuditResultOutbox.idempotency_key == idem_key)
    ).scalar_one_or_none()
    if existing is not None:
        return
    session.add(
        AuditResultOutbox(
            idempotency_key=idem_key,
            audit_run_id=audit_run.audit_run_id,
            call_id=audit_run.call_id,
            event_id=audit_run.event_id,
            topic=settings.kafka_topic_audit_results,
            partition_key=audit_run.call_id,
            payload={
                "audit_run_id": audit_run.audit_run_id,
                "call_id": audit_run.call_id,
                "event_id": audit_run.event_id,
                "policy_bundle_version": audit_run.policy_bundle_version,
                "deterministic_status": audit_run.deterministic_status,
                "ai_status": audit_run.ai_status,
                "ai_guard_status": audit_run.ai_guard_status,
                "final_status": audit_run.final_status,
                "completed_at": (
                    audit_run.completed_at.isoformat() if audit_run.completed_at else datetime.now(UTC).isoformat()
                ),
            },
            status="PENDING",
        )
    )


def process_transcript_event(
    session: Session,
    event_id: str,
    bundle: PolicyBundle,
    settings: Settings,
    llm_client: GroqAuditClient | None = None,
    defer_ai_review: bool = False,
) -> AuditRun:
    """Audit a single transcript event with short lock-free LLM execution and durable outbox."""
    started_perf = time.perf_counter()
    started_at = datetime.now(UTC)
    max_generation_attempts = 3

    for gen_attempt in range(1, max_generation_attempts + 1):
        # ── PHASE 1: Short transaction to claim/snapshot state and run deterministic engine ──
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
                extra={
                    "extra_data": {"call_id": call.call_id, "bundle_version": pinned_version, "error": str(exc)}
                },
            )
            completed_at = datetime.now(UTC)
            inconclusive_run = AuditRun(
                call_id=db_event.call_id,
                event_id=db_event.event_id,
                policy_bundle_version=pinned_version,
                policy_versions_snapshot={},
                audit_generation=call.audit_generation + 1,
                deterministic_status=AuditStatus.INCONCLUSIVE.value,
                ai_status=AIStatus.SKIPPED.value,
                final_status=AuditStatus.INCONCLUSIVE.value,
                latency_ms=round((time.perf_counter() - started_perf) * 1000.0, 3),
                started_at=started_at,
                completed_at=completed_at,
            )
            session.add(inconclusive_run)
            session.flush()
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
            call.audit_generation += 1
            all_run_statuses = list(
                session.execute(select(AuditRun.final_status).where(AuditRun.call_id == call.call_id)).scalars()
            )
            call.status = _compute_call_status(all_run_statuses)
            call.updated_at = completed_at
            _enqueue_audit_result_outbox(session, inconclusive_run, settings)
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
        workflow_events = _load_trusted_workflow_events(session, db_event.call_id)
        det_result = evaluate_event_deterministically(
            current_turn, history, effective_bundle, workflow_events=workflow_events
        )
        claimed_generation = call.audit_generation
        # Commit pinned policy version and RELEASE Call row lock before any external LLM HTTP I/O!
        session.commit()

        # ── PHASE 2: External LLM / Safeguard inference OUTSIDE any database transaction/lock ──
        llm_result: LLMReviewResult | None = None
        validated_llm_span: tuple[int, int, str] | None = None
        ai_mandatory = bool(settings.ai_enabled)
        built_ctx = build_conversation_context(
            call_id=current_turn.call_id,
            current_turn=current_turn,
            prior_turns=history,
            findings=det_result.findings,
            bundle=effective_bundle,
            workflow_events=workflow_events,
            max_turns=getattr(settings, "ai_max_context_turns", 12),
            max_chars=settings.ai_max_input_chars,
        )
        if det_result.needs_ai_review and defer_ai_review and ai_mandatory:
            llm_result = LLMReviewResult(
                ai_status=AIStatus.PENDING,
                model=(
                    settings.ollama_context_model or settings.ollama_model
                    if settings.ai_provider == "ollama"
                    else settings.ai_context_model
                ),
                prompt_version=settings.ai_prompt_version,
            )
        elif det_result.needs_ai_review and ai_mandatory:
            client = llm_client or GroqAuditClient(settings)
            flagged_ids = sorted({f.policy_id for f in det_result.findings})
            if hasattr(client, "evaluate_context"):
                raw_llm = client.evaluate_context(built_ctx)
            else:
                raw_llm = client.evaluate_ambiguous_turn(
                    speaker=current_turn.speaker.value,
                    transcript_text=current_turn.text,
                    flagged_policies=flagged_ids,
                )
            policy_evidence_map: dict[str, list[str]] = {}
            for f in det_result.findings:
                policy_evidence_map.setdefault(f.policy_id, []).append(f.evidence_text)
            llm_result, validated_llm_span = validate_llm_result(
                raw_llm,
                current_turn.text,
                set(flagged_ids) if flagged_ids else set(det_result.policy_versions.keys()),
                policy_evidence_map=policy_evidence_map or None,
                context=built_ctx,
            )
        elif not ai_mandatory:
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

        guard_on = (
            settings.ollama_guard_enabled if settings.ai_provider == "ollama" else settings.ai_guard_enabled
        )
        final_status, ai_status = aggregate_decision(
            det_result,
            llm_result,
            guard_enabled=guard_on,
            ai_required=settings.ai_required,
        )

        # ── PHASE 3: Short transaction with optimistic generation guard + atomic AuditResultOutbox ──
        session.expire_all()
        call_stmt_final = select(Call).where(Call.call_id == db_event.call_id)
        if session.bind is not None and session.bind.dialect.name == "postgresql":
            call_stmt_final = call_stmt_final.with_for_update()
        call_final = session.execute(call_stmt_final).scalar_one()

        existing_after = session.execute(
            select(AuditRun).where(
                AuditRun.event_id == db_event.event_id,
                AuditRun.policy_bundle_version == effective_bundle.bundle_version,
            )
        ).scalar_one_or_none()
        if existing_after is not None:
            return existing_after

        # Optimistic concurrency protection: stale worker or mid-inference workflow update cannot persist
        if call_final.audit_generation != claimed_generation:
            logger.warning(
                "Stale audit/workflow generation detected in Phase 3; recomputing or rejecting",
                extra={
                    "extra_data": {
                        "call_id": call_final.call_id,
                        "event_id": db_event.event_id,
                        "claimed_generation": claimed_generation,
                        "current_generation": call_final.audit_generation,
                        "attempt": gen_attempt,
                    }
                },
            )
            if (
                call_final.last_processed_sequence >= db_event.sequence_number
                or gen_attempt >= max_generation_attempts
            ):
                session.rollback()
                raise OutOfOrderEventError(
                    f"Stale audit generation {claimed_generation} != {call_final.audit_generation} "
                    f"for {db_event.event_id}"
                )
            session.rollback()
            continue

        break

    completed_at = datetime.now(UTC)
    latency_ms = round((time.perf_counter() - started_perf) * 1000.0, 3)
    new_generation = call_final.audit_generation + 1

    audit_run = AuditRun(
        call_id=db_event.call_id,
        event_id=db_event.event_id,
        policy_bundle_version=effective_bundle.bundle_version,
        policy_versions_snapshot=det_result.policy_versions,
        audit_generation=new_generation,
        deterministic_status=det_result.status.value,
        ai_status=ai_status.value,
        ai_model=llm_result.model if llm_result else None,
        ai_prompt_version=llm_result.prompt_version if llm_result else None,
        ai_guard_status=llm_result.guard_status if llm_result else None,
        ai_context_truncated=llm_result.context_truncated if llm_result else False,
        ai_raw_response=llm_result.raw_response if llm_result else None,
        final_status=final_status.value,
        latency_ms=latency_ms,
        started_at=started_at,
        completed_at=completed_at,
    )
    session.add(audit_run)
    session.flush()

    for finding in det_result.findings:
        # Ensure Violation status stays aligned when final_status is INCONCLUSIVE on ambiguous items
        v_status = finding.status
        if final_status == AuditStatus.INCONCLUSIVE and finding.status == ViolationStatus.NEEDS_REVIEW:
            v_status = ViolationStatus.INCONCLUSIVE
        session.add(
            Violation(
                audit_run_id=audit_run.audit_run_id,
                call_id=finding.call_id,
                event_id=finding.event_id,
                policy_id=finding.policy_id,
                policy_version=finding.policy_version,
                rule_id=finding.rule_id,
                severity=finding.severity.value,
                status=v_status.value,
                detection_method=finding.detection_method.value,
                speaker=finding.speaker.value,
                evidence_text=finding.evidence_text,
                start_offset=finding.start_offset,
                end_offset=finding.end_offset,
                event_timestamp=finding.event_timestamp,
                rationale=finding.rationale,
            )
        )

    if (
        llm_result is not None
        and llm_result.ai_status == AIStatus.VIOLATION_SUSPECTED
        and not det_result.findings
        and llm_result.payload is not None
        and llm_result.payload.policy_id in det_result.policy_versions
        and validated_llm_span is not None
    ):
        pol_id = llm_result.payload.policy_id
        pol_ver = det_result.policy_versions[pol_id]
        start_off, end_off, ev_text = validated_llm_span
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
    elif (
        (settings.ollama_guard_enabled if settings.ai_provider == "ollama" else settings.ai_guard_enabled)
        and llm_result is not None
        and llm_result.guard_status == "UNSAFE"
        and not det_result.findings
        and "P05" in det_result.policy_versions
    ):
        session.add(
            Violation(
                audit_run_id=audit_run.audit_run_id,
                call_id=current_turn.call_id,
                event_id=current_turn.event_id,
                policy_id="P05",
                policy_version=det_result.policy_versions["P05"],
                rule_id="LLAMA_GUARD_UNSAFE",
                severity=ViolationSeverity.HIGH.value,
                status=ViolationStatus.NEEDS_REVIEW.value,
                detection_method=DetectionMethod.LLM_CONTEXTUAL.value,
                speaker=current_turn.speaker.value,
                evidence_text=current_turn.text,
                start_offset=0,
                end_offset=len(current_turn.text),
                event_timestamp=current_turn.timestamp,
                rationale="Secondary Llama Guard classifier flagged unsafe content for human review.",
            )
        )

    if ai_status == AIStatus.PENDING:
        idem_key = (
            f"{audit_run.audit_run_id}:{current_turn.event_id}"
            f":{effective_bundle.bundle_version}:EVENT_CONTEXTUAL"
        )
        ai_task = AIReviewTask(
            idempotency_key=idem_key,
            call_id=current_turn.call_id,
            audit_run_id=audit_run.audit_run_id,
            event_id=current_turn.event_id,
            source_event_ids=built_ctx.source_event_ids,
            policy_bundle_version=effective_bundle.bundle_version,
            policy_ids=sorted(
                {f.policy_id for f in det_result.findings} or effective_bundle.contextual_policy_ids()
            ),
            review_purpose="EVENT_CONTEXTUAL",
            context_digest=built_ctx.context_digest,
            status="PENDING",
            model_name=(
                settings.ollama_context_model or settings.ollama_model
                if settings.ai_provider == "ollama"
                else settings.ai_context_model
            ),
            prompt_version=settings.ai_prompt_version,
        )
        session.add(ai_task)
        session.flush()

    db_event_ref = session.execute(
        select(TranscriptEvent).where(TranscriptEvent.event_id == event_id)
    ).scalar_one()
    db_event_ref.processing_status = "PROCESSED"
    db_event_ref.processed_at = completed_at
    if db_event_ref.sequence_number > call_final.last_processed_sequence:
        call_final.last_processed_sequence = db_event_ref.sequence_number
    call_final.audit_generation = new_generation

    all_run_statuses = list(
        session.execute(select(AuditRun.final_status).where(AuditRun.call_id == call_final.call_id)).scalars()
    )
    call_final.status = _compute_call_status(all_run_statuses)
    call_final.updated_at = completed_at

    _enqueue_audit_result_outbox(session, audit_run, settings)

    try:
        session.commit()
    except IntegrityError:
        session.rollback()
        return session.execute(
            select(AuditRun).where(
                AuditRun.event_id == db_event_ref.event_id,
                AuditRun.policy_bundle_version == effective_bundle.bundle_version,
            )
        ).scalar_one()

    logger.info(
        "Completed audit run for transcript event",
        extra={
            "extra_data": {
                "audit_run_id": audit_run.audit_run_id,
                "call_id": call_final.call_id,
                "event_id": db_event_ref.event_id,
                "sequence_number": db_event_ref.sequence_number,
                "final_status": audit_run.final_status,
                "policy_bundle_version": audit_run.policy_bundle_version,
                "latency_ms": audit_run.latency_ms,
            }
        },
    )
    return audit_run


def evaluate_call_completion(
    session: Session,
    call_id: str,
    bundle: PolicyBundle,
    settings: Settings,
    llm_client: GroqAuditClient | None = None,
) -> dict[str, object]:
    """Explicit conversation-level validation across the final immutable event sequence."""
    call = session.get(Call, call_id)
    if call is None:
        raise ValueError(f"Call '{call_id}' not found")

    pinned_version = call.active_policy_version or bundle.bundle_version
    effective_bundle = load_bundle_for_version(session, pinned_version)
    conv_policy_ids = sorted(effective_bundle.conversation_level_policy_ids())

    turns_rows = (
        session.execute(
            select(TranscriptEvent)
            .where(TranscriptEvent.call_id == call_id)
            .order_by(TranscriptEvent.sequence_number.asc())
        )
        .scalars()
        .all()
    )
    if not turns_rows:
        return {
            "call_id": call_id,
            "status": call.status,
            "evaluated_policies": conv_policy_ids,
            "created_tasks": 0,
        }

    turns = [
        TranscriptTurn(
            event_id=r.event_id,
            call_id=r.call_id,
            sequence_number=r.sequence_number,
            speaker=Speaker(r.speaker),
            text=r.text,
            timestamp=r.event_timestamp,
            metadata=r.metadata_json or {},
        )
        for r in turns_rows
    ]
    last_turn = turns[-1]
    prior_turns = turns[:-1]
    workflow_events = _load_trusted_workflow_events(session, call_id)
    ctx = build_conversation_context(
        call_id=call_id,
        current_turn=last_turn,
        prior_turns=prior_turns,
        findings=[],
        bundle=effective_bundle,
        workflow_events=workflow_events,
        max_turns=getattr(settings, "ai_max_context_turns", 50),
        max_chars=settings.ai_max_input_chars,
    )

    last_run = (
        session.execute(
            select(AuditRun)
            .where(AuditRun.call_id == call_id)
            .order_by(AuditRun.completed_at.desc())
            .limit(1)
        )
        .scalars()
        .first()
    )
    if last_run is None:
        return {
            "call_id": call_id,
            "status": call.status,
            "evaluated_policies": conv_policy_ids,
            "created_tasks": 0,
        }

    idem_key = f"{last_run.audit_run_id}:{last_turn.event_id}:{pinned_version}:CONVERSATION_COMPLETION"
    existing_task = session.execute(
        select(AIReviewTask).where(AIReviewTask.idempotency_key == idem_key)
    ).scalar_one_or_none()
    if existing_task is not None:
        return {
            "call_id": call_id,
            "status": call.status,
            "ai_task_id": existing_task.ai_task_id,
            "task_status": existing_task.status,
            "duplicate": True,
        }

    ai_mandatory = bool(settings.ai_enabled)
    task = AIReviewTask(
        idempotency_key=idem_key,
        call_id=call_id,
        audit_run_id=last_run.audit_run_id,
        event_id=last_turn.event_id,
        source_event_ids=ctx.source_event_ids,
        policy_bundle_version=pinned_version,
        policy_ids=conv_policy_ids,
        review_purpose="CONVERSATION_COMPLETION",
        context_digest=ctx.context_digest,
        status="PENDING",
        model_name=(
            settings.ollama_context_model or settings.ollama_model
            if settings.ai_provider == "ollama"
            else settings.ai_context_model
        ),
        prompt_version=settings.ai_prompt_version,
    )
    session.add(task)

    if llm_client is not None and ai_mandatory:
        raw_llm = llm_client.evaluate_context(ctx)
        validated, _span = validate_llm_result(raw_llm, last_turn.text, set(conv_policy_ids), context=ctx)
        if validated is not None:
            task.contextual_verdict = validated.payload.verdict if validated.payload else validated.ai_status.value
            task.confidence = validated.payload.confidence if validated.payload else None
            task.inference_latency_ms = validated.latency_ms
            if validated.ai_status in (AIStatus.FAILED, AIStatus.TIMEOUT, AIStatus.INCONCLUSIVE):
                task.status = "INCONCLUSIVE"
                task.error_message = validated.error
            else:
                task.status = "COMPLETED"
            task.completed_at = datetime.now(UTC)

    session.commit()
    return {
        "call_id": call_id,
        "status": call.status,
        "ai_task_id": task.ai_task_id,
        "task_status": task.status,
        "evaluated_policies": conv_policy_ids,
        "duplicate": False,
    }
