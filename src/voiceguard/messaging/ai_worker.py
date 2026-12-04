"""Dedicated AI review worker consuming voiceguard.ai-review / durable AIReviewTask queue."""

import signal
import time
from datetime import UTC, datetime, timedelta
from typing import Any

from sqlalchemy import select
from sqlalchemy.orm import Session, sessionmaker

from voiceguard.config import Settings, get_settings
from voiceguard.database.models import AIReviewTask, AuditRun, Call, TranscriptEvent, Violation
from voiceguard.database.session import create_db_engine, create_session_factory, run_migrations
from voiceguard.detection.engine import (
    DeterministicEvaluationResult,
    TranscriptTurn,
    evaluate_event_deterministically,
)
from voiceguard.evaluation.evaluator import (
    _compute_call_status,
    _enqueue_audit_result_outbox,
    _load_trusted_workflow_events,
    aggregate_decision,
    validate_llm_result,
)
from voiceguard.llm.context_builder import build_conversation_context
from voiceguard.llm.groq_client import GroqAuditClient
from voiceguard.messaging.kafka_client import (
    ConfluentKafkaConsumer,
    ConfluentKafkaProducer,
    MessageProducer,
    ensure_topics_exist,
)
from voiceguard.messaging.outbox_publisher import publish_pending_audit_result_outbox_batch
from voiceguard.messaging.worker import compute_retry_backoff_seconds
from voiceguard.observability.logging import configure_logging, get_logger
from voiceguard.policies.registry import load_bundle_for_version
from voiceguard.schemas.events import (
    AIStatus,
    AuditStatus,
    DetectionMethod,
    Speaker,
    ViolationSeverity,
    ViolationStatus,
)

logger = get_logger(__name__)


def publish_pending_ai_review_tasks(
    session: Session,
    producer: MessageProducer,
    settings: Settings,
    now: datetime | None = None,
) -> int:
    """Publish due AIReviewTask rows (PENDING / RETRY_PENDING) to voiceguard.ai-review."""
    cur_time = now or datetime.now(UTC)
    tasks = (
        session.execute(
            select(AIReviewTask)
            .where(
                AIReviewTask.status.in_(("PENDING", "RETRY_PENDING")),
                AIReviewTask.next_attempt_at <= cur_time,
            )
            .order_by(AIReviewTask.created_at.asc())
            .limit(settings.outbox_batch_size)
        )
        .scalars()
        .all()
    )
    published = 0
    for task in tasks:
        try:
            producer.publish(
                topic=settings.kafka_topic_ai_review,
                key=task.call_id,
                value={
                    "ai_task_id": task.ai_task_id,
                    "audit_run_id": task.audit_run_id,
                    "call_id": task.call_id,
                    "event_id": task.event_id,
                    "policy_bundle_version": task.policy_bundle_version,
                },
            )
            task.status = "QUEUED"
            published += 1
        except Exception as exc:  # noqa: BLE001
            task.error_message = str(exc)
    if published > 0:
        session.commit()
    return published


def process_ai_review_task(
    session: Session,
    ai_task_id: str,
    settings: Settings,
    llm_client: GroqAuditClient | None = None,
    producer: MessageProducer | None = None,
    now: datetime | None = None,
) -> AIReviewTask:
    """Execute Phase 1->2->3 contextual AI & Safeguard evaluation for a durable AIReviewTask."""
    cur_time = now or datetime.now(UTC)
    task = session.get(AIReviewTask, ai_task_id)
    if task is None:
        raise ValueError(f"AIReviewTask '{ai_task_id}' not found")
    if task.status == "COMPLETED":
        return task

    call = session.get(Call, task.call_id)
    audit_run = session.get(AuditRun, task.audit_run_id)
    db_event = session.execute(
        select(TranscriptEvent).where(TranscriptEvent.event_id == task.event_id)
    ).scalar_one_or_none()
    if call is None or audit_run is None or db_event is None:
        task.status = "FAILED"
        task.error_message = "Missing Call, AuditRun, or TranscriptEvent for AIReviewTask"
        task.completed_at = cur_time
        session.commit()
        return task

    # Phase 1: Snapshot state + build conversation context
    claimed_generation = call.audit_generation
    bundle = load_bundle_for_version(session, task.policy_bundle_version)
    prior_rows = (
        session.execute(
            select(TranscriptEvent)
            .where(
                TranscriptEvent.call_id == task.call_id,
                TranscriptEvent.sequence_number < db_event.sequence_number,
            )
            .order_by(TranscriptEvent.sequence_number.asc())
        )
        .scalars()
        .all()
    )
    history = [
        TranscriptTurn(
            event_id=r.event_id,
            call_id=r.call_id,
            sequence_number=r.sequence_number,
            speaker=Speaker(r.speaker),
            text=r.text,
            timestamp=r.event_timestamp,
            metadata=r.metadata_json or {},
        )
        for r in prior_rows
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
    workflow_events = _load_trusted_workflow_events(session, task.call_id)
    det_result: DeterministicEvaluationResult = evaluate_event_deterministically(
        current_turn, history, bundle, workflow_events=workflow_events
    )
    ctx = build_conversation_context(
        call_id=task.call_id,
        current_turn=current_turn,
        prior_turns=history,
        findings=det_result.findings,
        bundle=bundle,
        workflow_events=workflow_events,
        max_turns=getattr(settings, "ai_max_context_turns", 12),
        max_chars=settings.ai_max_input_chars,
    )
    session.commit()

    # Phase 2: External Groq Cloud API inference OUTSIDE DB locks
    client = llm_client or GroqAuditClient(settings)
    raw_llm = client.evaluate_context(ctx)
    policy_evidence_map: dict[str, list[str]] = {}
    for f in det_result.findings:
        policy_evidence_map.setdefault(f.policy_id, []).append(f.evidence_text)
    validated_llm, validated_span = validate_llm_result(
        raw_llm,
        current_turn.text,
        set(task.policy_ids) or set(det_result.policy_versions.keys()),
        policy_evidence_map=policy_evidence_map or None,
        context=ctx,
    )

    # Phase 3: Optimistic audit_generation guard + durable persistence
    session.expire_all()
    call_final = session.get(Call, task.call_id)
    task_final = session.get(AIReviewTask, ai_task_id)
    run_final = session.get(AuditRun, task.audit_run_id)
    assert call_final is not None and task_final is not None and run_final is not None

    if call_final.audit_generation != claimed_generation:
        task_final.status = "INCONCLUSIVE"
        task_final.error_message = (
            f"Stale audit_generation ({claimed_generation} != {call_final.audit_generation}); result discarded"
        )
        task_final.completed_at = datetime.now(UTC)
        session.commit()
        return task_final

    assert validated_llm is not None
    task_final.inference_latency_ms = validated_llm.latency_ms
    task_final.model_name = validated_llm.model
    task_final.prompt_version = validated_llm.prompt_version
    if validated_llm.guard_result is not None:
        task_final.safety_classification = {
            "status": validated_llm.guard_result.status,
            "raw_categories": validated_llm.guard_result.raw_categories,
            "mapped_policies": validated_llm.guard_result.mapped_policies,
            "model_name": validated_llm.guard_result.model_name,
            "taxonomy_version": validated_llm.guard_result.taxonomy_version,
        }

    # Retryable AI outage/timeout -> durable delayed retry (never mark COMPLIANT!)
    if validated_llm.ai_status in (AIStatus.FAILED, AIStatus.TIMEOUT):
        next_retry = task_final.retry_count + 1
        if next_retry <= settings.kafka_max_retries:
            backoff_s = compute_retry_backoff_seconds(next_retry, settings)
            task_final.retry_count = next_retry
            task_final.status = "RETRY_PENDING"
            task_final.next_attempt_at = cur_time + timedelta(seconds=backoff_s)
            task_final.error_message = validated_llm.error
            session.commit()
            return task_final

        # Exhausted retries -> INCONCLUSIVE
        task_final.status = "INCONCLUSIVE"
        task_final.error_message = validated_llm.error
        task_final.completed_at = datetime.now(UTC)
        run_final.ai_status = validated_llm.ai_status.value
        run_final.ai_guard_status = validated_llm.guard_status
        run_final.final_status = AuditStatus.INCONCLUSIVE.value
        all_statuses = list(
            session.execute(select(AuditRun.final_status).where(AuditRun.call_id == call_final.call_id)).scalars()
        )
        call_final.status = _compute_call_status(all_statuses)
        call_final.updated_at = datetime.now(UTC)
        session.commit()
        return task_final

    guard_on = (
        settings.ollama_guard_enabled if settings.ai_provider == "ollama" else settings.ai_guard_enabled
    )
    final_status, ai_status = aggregate_decision(
        det_result,
        validated_llm,
        guard_enabled=guard_on,
        ai_required=settings.ai_required,
    )
    task_final.contextual_verdict = (
        validated_llm.payload.verdict if validated_llm.payload else validated_llm.ai_status.value
    )
    task_final.confidence = validated_llm.payload.confidence if validated_llm.payload else None
    if validated_llm.payload and validated_llm.payload.evidence_items:
        task_final.evidence_references = [
            item.model_dump(mode="json") for item in validated_llm.payload.evidence_items
        ]
    elif validated_span is not None:
        task_final.evidence_references = [
            {"event_id": current_turn.event_id, "evidence_quote": validated_span[2]}
        ]
    task_final.status = "INCONCLUSIVE" if final_status == AuditStatus.INCONCLUSIVE else "COMPLETED"
    task_final.error_message = validated_llm.error
    task_final.completed_at = datetime.now(UTC)

    run_final.ai_status = ai_status.value
    run_final.ai_model = validated_llm.model
    run_final.ai_prompt_version = validated_llm.prompt_version
    run_final.ai_guard_status = validated_llm.guard_status
    run_final.ai_context_truncated = validated_llm.context_truncated
    run_final.ai_raw_response = validated_llm.raw_response
    run_final.final_status = final_status.value

    if (
        validated_llm.ai_status == AIStatus.VIOLATION_SUSPECTED
        and not det_result.findings
        and validated_llm.payload is not None
        and validated_llm.payload.policy_id in det_result.policy_versions
        and validated_span is not None
    ):
        pol_id = validated_llm.payload.policy_id
        session.add(
            Violation(
                audit_run_id=run_final.audit_run_id,
                call_id=current_turn.call_id,
                event_id=current_turn.event_id,
                policy_id=pol_id,
                policy_version=det_result.policy_versions[pol_id],
                rule_id="LLM_CONTEXTUAL_REVIEW",
                severity=ViolationSeverity.HIGH.value,
                status=ViolationStatus.NEEDS_REVIEW.value,
                detection_method=DetectionMethod.LLM_CONTEXTUAL.value,
                speaker=current_turn.speaker.value,
                evidence_text=validated_span[2],
                start_offset=validated_span[0],
                end_offset=validated_span[1],
                event_timestamp=current_turn.timestamp,
                rationale=validated_llm.payload.rationale,
            )
        )

    session.flush()
    all_statuses = list(
        session.execute(select(AuditRun.final_status).where(AuditRun.call_id == call_final.call_id)).scalars()
    )
    call_final.status = _compute_call_status(all_statuses)
    call_final.updated_at = datetime.now(UTC)
    _enqueue_audit_result_outbox(session, run_final, settings)
    session.commit()

    if producer is not None:
        try:
            publish_pending_audit_result_outbox_batch(session, producer, settings)
        except Exception:  # noqa: BLE001
            pass

    return task_final


def run_ai_worker_loop(
    session_factory: sessionmaker[Session],
    producer: MessageProducer,
    settings: Settings,
    consumer: Any = None,
    max_iterations: int | None = None,
) -> None:
    """Continuously consume voiceguard.ai-review and drain due AIReviewTask items."""
    running = True

    def _stop(_signum: int, _frame: object) -> None:
        nonlocal running
        running = False

    signal.signal(signal.SIGINT, _stop)
    signal.signal(signal.SIGTERM, _stop)

    if consumer is None:
        consumer = ConfluentKafkaConsumer(
            bootstrap_servers=settings.kafka_bootstrap_servers,
            group_id=f"{settings.kafka_consumer_group}-ai",
            topics=[settings.kafka_topic_ai_review],
        )
    llm_client = GroqAuditClient(settings)
    logger.info("Starting VoiceGuard AI review worker loop")
    iterations = 0
    try:
        while running and (max_iterations is None or iterations < max_iterations):
            iterations += 1
            msg = consumer.poll_message(timeout_seconds=0.5)
            if msg is not None and isinstance(msg.value, dict):
                try:
                    ai_task_id = msg.value.get("ai_task_id")
                    if ai_task_id:
                        with session_factory() as session:
                            process_ai_review_task(
                                session,
                                ai_task_id=ai_task_id,
                                settings=settings,
                                llm_client=llm_client,
                                producer=producer,
                            )
                except Exception as exc:  # noqa: BLE001
                    logger.error("AI worker message error", extra={"extra_data": {"error": str(exc)}})
                finally:
                    consumer.commit_message(msg)
            elif msg is not None:
                consumer.commit_message(msg)
            else:
                with session_factory() as session:
                    publish_pending_ai_review_tasks(session, producer, settings)
                time.sleep(0.2)
    finally:
        consumer.close()


def main() -> None:
    settings = get_settings()
    configure_logging(settings.log_level)
    engine = create_db_engine(settings)
    run_migrations(settings.database_url)
    session_factory = create_session_factory(engine)
    topics = [settings.kafka_topic_ai_review, settings.kafka_topic_audit_results]
    for attempt in range(1, 16):
        try:
            ensure_topics_exist(settings.kafka_bootstrap_servers, topics)
            break
        except Exception as exc:  # noqa: BLE001
            logger.warning(
                "Waiting for Kafka broker readiness",
                extra={"extra_data": {"attempt": attempt, "error": str(exc)}},
            )
            time.sleep(2.0)
    producer = ConfluentKafkaProducer(settings.kafka_bootstrap_servers)
    run_ai_worker_loop(session_factory, producer, settings)


if __name__ == "__main__":
    main()
