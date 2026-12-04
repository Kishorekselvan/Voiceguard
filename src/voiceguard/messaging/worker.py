"""Kafka audit worker consuming call events with idempotency, ordering, retries, and DLQ."""

import signal
import time
from datetime import UTC, datetime

from sqlalchemy import select
from sqlalchemy.orm import Session, sessionmaker

from voiceguard.config import Settings, get_settings
from voiceguard.database.models import ProcessingFailure, TranscriptEvent
from voiceguard.database.session import create_db_engine, create_session_factory, init_db
from voiceguard.evaluation.evaluator import OutOfOrderEventError, process_transcript_event
from voiceguard.llm.ollama_client import OllamaAuditClient
from voiceguard.messaging.kafka_client import (
    BrokerMessage,
    ConfluentKafkaConsumer,
    ConfluentKafkaProducer,
    MessageConsumer,
    MessageProducer,
    ensure_topics_exist,
)
from voiceguard.observability.logging import configure_logging, get_logger
from voiceguard.policies.registry import PolicyBundle, load_policy_bundle, sync_policies_to_db

logger = get_logger(__name__)


def process_broker_message(
    session: Session,
    message: BrokerMessage,
    producer: MessageProducer,
    bundle: PolicyBundle,
    settings: Settings,
    llm_client: OllamaAuditClient | None = None,
) -> str:
    """Process a single Kafka message, routing retries and unrecoverable failures to DLQ."""
    payload = dict(message.value)
    event_id = str(payload.get("event_id", ""))
    call_id = str(payload.get("call_id", message.key or "unknown"))
    retry_attempt = int(payload.get("retry_attempt", 0))

    if not event_id:
        session.add(
            ProcessingFailure(
                event_id="missing",
                call_id=call_id,
                stage="DLQ",
                error_type="MalformedMessageError",
                error_message="Missing event_id in Kafka message payload",
                retry_count=retry_attempt,
                is_dead_letter=True,
                payload=payload,
            )
        )
        session.commit()
        producer.publish(
            topic=settings.kafka_topic_dlq,
            key=call_id,
            value={**payload, "dlq_reason": "Missing event_id"},
        )
        return "DLQ"

    try:
        if payload.get("force_error"):
            raise RuntimeError(str(payload["force_error"]))

        audit_run = process_transcript_event(
            session=session,
            event_id=event_id,
            bundle=bundle,
            settings=settings,
            llm_client=llm_client,
        )

        # Publish downstream audit result event (best-effort; DB already durable)
        try:
            producer.publish(
                topic=settings.kafka_topic_audit_results,
                key=call_id,
                value={
                    "audit_run_id": audit_run.audit_run_id,
                    "call_id": audit_run.call_id,
                    "event_id": audit_run.event_id,
                    "policy_bundle_version": audit_run.policy_bundle_version,
                    "deterministic_status": audit_run.deterministic_status,
                    "ai_status": audit_run.ai_status,
                    "final_status": audit_run.final_status,
                    "completed_at": (
                        audit_run.completed_at.isoformat()
                        if audit_run.completed_at
                        else datetime.now(UTC).isoformat()
                    ),
                },
            )
        except Exception as pub_exc:  # noqa: BLE001
            logger.warning(
                "Failed to emit audit result notification; DB audit remains durable",
                extra={"extra_data": {"event_id": event_id, "error": str(pub_exc)}},
            )

        return "PROCESSED"

    except OutOfOrderEventError as exc:
        session.rollback()
        next_attempt = retry_attempt + 1
        max_ordering = settings.ordering_wait_max_retries
        if next_attempt <= max_ordering:
            if settings.ordering_retry_delay_ms > 0:
                time.sleep(settings.ordering_retry_delay_ms / 1000.0)
            session.add(
                ProcessingFailure(
                    event_id=event_id,
                    call_id=call_id,
                    stage="ORDERING_WAIT",
                    error_type=type(exc).__name__,
                    error_message=str(exc),
                    retry_count=next_attempt,
                    is_dead_letter=False,
                    payload=payload,
                )
            )
            session.commit()
            producer.publish(
                topic=settings.kafka_topic_retry,
                key=call_id,
                value={**payload, "retry_attempt": next_attempt, "last_error": str(exc)},
            )
            return "RETRIED"

        return _send_to_dlq(session, producer, settings, event_id, call_id, payload, next_attempt, exc)

    except Exception as exc:  # noqa: BLE001
        session.rollback()
        next_attempt = retry_attempt + 1
        if next_attempt <= settings.kafka_max_retries:
            session.add(
                ProcessingFailure(
                    event_id=event_id,
                    call_id=call_id,
                    stage="WORKER_CONSUME",
                    error_type=type(exc).__name__,
                    error_message=str(exc),
                    retry_count=next_attempt,
                    is_dead_letter=False,
                    payload=payload,
                )
            )
            session.commit()
            producer.publish(
                topic=settings.kafka_topic_retry,
                key=call_id,
                value={**payload, "retry_attempt": next_attempt, "last_error": str(exc)},
            )
            logger.warning(
                "Worker routed failed message to retry topic",
                extra={
                    "extra_data": {
                        "event_id": event_id,
                        "call_id": call_id,
                        "retry_attempt": next_attempt,
                        "error": str(exc),
                    }
                },
            )
            return "RETRIED"

        return _send_to_dlq(session, producer, settings, event_id, call_id, payload, next_attempt, exc)


def _send_to_dlq(
    session: Session,
    producer: MessageProducer,
    settings: Settings,
    event_id: str,
    call_id: str,
    payload: dict[str, object],
    retry_attempt: int,
    exc: Exception,
) -> str:
    ev = session.execute(select(TranscriptEvent).where(TranscriptEvent.event_id == event_id)).scalar_one_or_none()
    if ev is not None:
        ev.processing_status = "DLQ"

    session.add(
        ProcessingFailure(
            event_id=event_id,
            call_id=call_id,
            stage="DLQ",
            error_type=type(exc).__name__,
            error_message=str(exc),
            retry_count=retry_attempt,
            is_dead_letter=True,
            payload=payload,
        )
    )
    session.commit()

    producer.publish(
        topic=settings.kafka_topic_dlq,
        key=call_id,
        value={**payload, "retry_attempt": retry_attempt, "dlq_reason": str(exc)},
    )
    logger.error(
        "Moved unrecoverable event to DLQ",
        extra={
            "extra_data": {
                "event_id": event_id,
                "call_id": call_id,
                "retry_attempt": retry_attempt,
                "error": str(exc),
            }
        },
    )
    return "DLQ"


def drain_broker_messages(
    session_factory: sessionmaker[Session],
    consumer: MessageConsumer,
    producer: MessageProducer,
    bundle: PolicyBundle,
    settings: Settings,
    max_messages: int = 1000,
    llm_client: OllamaAuditClient | None = None,
) -> dict[str, int]:
    """Process currently queued messages from a broker (used in tests and single-pass runs)."""
    stats = {"PROCESSED": 0, "RETRIED": 0, "DLQ": 0}
    for _ in range(max_messages):
        msg = consumer.poll_message(timeout_seconds=0.1)
        if msg is None:
            break
        with session_factory() as session:
            outcome = process_broker_message(
                session=session,
                message=msg,
                producer=producer,
                bundle=bundle,
                settings=settings,
                llm_client=llm_client,
            )
        consumer.commit_message(msg)
        stats[outcome] = stats.get(outcome, 0) + 1
    return stats


def run_worker_loop(
    session_factory: sessionmaker[Session],
    consumer: MessageConsumer,
    producer: MessageProducer,
    bundle: PolicyBundle,
    settings: Settings,
) -> None:
    """Continuously poll Kafka topics and commit offsets only after durable persistence."""
    running = True

    def _stop(_signum: int, _frame: object) -> None:
        nonlocal running
        running = False

    signal.signal(signal.SIGINT, _stop)
    signal.signal(signal.SIGTERM, _stop)

    logger.info("Starting VoiceGuard audit worker loop")
    try:
        while running:
            msg = consumer.poll_message(timeout_seconds=0.5)
            if msg is None:
                continue
            with session_factory() as session:
                process_broker_message(
                    session=session,
                    message=msg,
                    producer=producer,
                    bundle=bundle,
                    settings=settings,
                )
            # Commit Kafka offset strictly AFTER durable DB persistence or retry/DLQ handoff
            consumer.commit_message(msg)
    finally:
        consumer.close()


def main() -> None:
    settings = get_settings()
    configure_logging(settings.log_level)
    engine = create_db_engine(settings)
    init_db(engine)
    session_factory = create_session_factory(engine)

    bundle = load_policy_bundle(settings.policy_file_path)
    with session_factory() as session:
        sync_policies_to_db(session, bundle)

    topics = [
        settings.kafka_topic_call_events,
        settings.kafka_topic_audit_results,
        settings.kafka_topic_retry,
        settings.kafka_topic_dlq,
    ]
    for attempt in range(1, 16):
        try:
            ensure_topics_exist(settings.kafka_bootstrap_servers, topics)
            break
        except Exception as exc:  # noqa: BLE001
            logger.warning(
                "Worker waiting for Kafka broker readiness",
                extra={"extra_data": {"attempt": attempt, "error": str(exc)}},
            )
            time.sleep(2.0)

    producer = ConfluentKafkaProducer(settings.kafka_bootstrap_servers)
    consumer = ConfluentKafkaConsumer(
        bootstrap_servers=settings.kafka_bootstrap_servers,
        group_id=settings.kafka_consumer_group,
        topics=[settings.kafka_topic_call_events, settings.kafka_topic_retry],
    )
    run_worker_loop(session_factory, consumer, producer, bundle, settings)


if __name__ == "__main__":
    main()
