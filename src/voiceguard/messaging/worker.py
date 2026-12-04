"""Kafka audit worker consuming call events with exponential backoff, jitter, durable outbox, and DLQ."""

import random
import signal
import time
from datetime import UTC, datetime, timedelta
from typing import Any

from sqlalchemy import select
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session, sessionmaker

from voiceguard.config import Settings, get_settings
from voiceguard.database.models import ProcessingFailure, TranscriptEvent
from voiceguard.database.session import create_db_engine, create_session_factory, run_migrations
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
from voiceguard.messaging.outbox_publisher import publish_pending_audit_result_outbox_batch
from voiceguard.observability.logging import configure_logging, get_logger
from voiceguard.policies.registry import PolicyBundle, load_policy_bundle, sync_policies_to_db

logger = get_logger(__name__)


def _safe_int(val: Any, default: int = 0) -> int:
    try:
        return int(val)
    except (TypeError, ValueError):
        return default


def compute_retry_backoff_seconds(attempt: int, settings: Settings, jitter_ratio: float | None = None) -> float:
    """Compute bounded exponential retry backoff with jitter to prevent retry storms."""
    base_ms = max(0, settings.kafka_retry_backoff_ms)
    max_ms = max(base_ms, getattr(settings, "kafka_retry_max_backoff_ms", 15000))
    raw_ms = min(max_ms, base_ms * (2 ** max(0, attempt - 1)))
    ratio = random.uniform(0.0, 0.25) if jitter_ratio is None else max(0.0, jitter_ratio)
    return round((raw_ms * (1.0 + ratio)) / 1000.0, 4)


def _send_to_dlq(
    session: Session,
    producer: MessageProducer,
    settings: Settings,
    event_id: str,
    call_id: str,
    payload: dict[str, Any],
    retry_attempt: int,
    error_type: str,
    error_message: str,
) -> str:
    """Persist durable DLQ state in PostgreSQL, then best-effort publish to Kafka DLQ topic."""
    try:
        if event_id and event_id != "malformed":
            ev = session.execute(
                select(TranscriptEvent).where(TranscriptEvent.event_id == event_id)
            ).scalar_one_or_none()
            if ev is not None:
                ev.processing_status = "DLQ"

        session.add(
            ProcessingFailure(
                event_id=event_id or "malformed",
                call_id=call_id or "unknown",
                stage="DLQ",
                error_type=error_type,
                error_message=error_message,
                retry_count=retry_attempt,
                is_dead_letter=True,
                payload=payload,
            )
        )
        session.commit()
    except SQLAlchemyError as db_exc:
        session.rollback()
        logger.error(
            "Failed to persist DLQ state to PostgreSQL",
            extra={"extra_data": {"event_id": event_id, "error": str(db_exc)}},
        )
        raise

    try:
        producer.publish(
            topic=settings.kafka_topic_dlq,
            key=call_id or "unknown",
            value={**payload, "retry_attempt": retry_attempt, "dlq_reason": error_message},
        )
    except Exception as dlq_exc:  # noqa: BLE001
        logger.error(
            "Kafka DLQ publish failed; durable DLQ failure preserved in PostgreSQL",
            extra={"extra_data": {"event_id": event_id, "call_id": call_id, "error": str(dlq_exc)}},
        )
        try:
            session.add(
                ProcessingFailure(
                    event_id=event_id or "malformed",
                    call_id=call_id or "unknown",
                    stage="DLQ_PUBLISH_FAILED",
                    error_type=type(dlq_exc).__name__,
                    error_message=str(dlq_exc),
                    retry_count=retry_attempt,
                    is_dead_letter=True,
                    payload=payload,
                )
            )
            session.commit()
        except SQLAlchemyError:
            session.rollback()
        return "DLQ_PERSISTED_ONLY"

    logger.error(
        "Moved unrecoverable event to DLQ",
        extra={
            "extra_data": {
                "event_id": event_id,
                "call_id": call_id,
                "retry_attempt": retry_attempt,
                "error": error_message,
            }
        },
    )
    return "DLQ"


def process_broker_message(
    session: Session,
    message: BrokerMessage,
    producer: MessageProducer,
    bundle: PolicyBundle,
    settings: Settings,
    llm_client: OllamaAuditClient | None = None,
) -> str:
    """Process one Kafka message safely with durable AuditResultOutbox and exponential retry backoff."""
    if message.decode_error or not isinstance(message.value, dict):
        raw_preview = (
            message.raw_bytes.decode("utf-8", errors="replace")[:500] if message.raw_bytes is not None else ""
        )
        return _send_to_dlq(
            session=session,
            producer=producer,
            settings=settings,
            event_id="malformed",
            call_id=message.key or "unknown",
            payload={"raw_preview": raw_preview, "topic": message.topic},
            retry_attempt=0,
            error_type="MalformedMessageError",
            error_message=message.decode_error or "Non-object payload",
        )

    payload = dict(message.value)
    event_id_raw = payload.get("event_id")
    call_id = str(payload.get("call_id") or message.key or "unknown")
    retry_attempt = _safe_int(payload.get("retry_attempt", 0), default=0)

    if not isinstance(event_id_raw, str) or not event_id_raw.strip():
        return _send_to_dlq(
            session=session,
            producer=producer,
            settings=settings,
            event_id="malformed",
            call_id=call_id,
            payload=payload,
            retry_attempt=retry_attempt,
            error_type="MalformedMessageError",
            error_message="Missing or invalid event_id in Kafka message payload",
        )

    event_id = event_id_raw.strip()

    # Enforce next_retry_at on retry-topic messages so early deliveries are not processed prematurely
    if message.topic == settings.kafka_topic_retry and payload.get("next_retry_at"):
        try:
            due_at = datetime.fromisoformat(str(payload["next_retry_at"]))
            if due_at.tzinfo is None:
                due_at = due_at.replace(tzinfo=UTC)
            remaining_s = (due_at.astimezone(UTC) - datetime.now(UTC)).total_seconds()
            if remaining_s > 0.1:
                producer.publish(topic=settings.kafka_topic_retry, key=call_id, value=payload)
                return "DEFERRED"
            if remaining_s > 0:
                time.sleep(remaining_s)
        except ValueError:
            pass

    try:
        if payload.get("force_error"):
            raise RuntimeError(str(payload["force_error"]))

        process_transcript_event(
            session=session,
            event_id=event_id,
            bundle=bundle,
            settings=settings,
            llm_client=llm_client,
        )

        # Best-effort immediate flush of AuditResultOutbox; if Kafka fails, outbox retains PENDING/RETRY_PENDING
        try:
            publish_pending_audit_result_outbox_batch(session, producer, settings)
        except Exception as pub_exc:  # noqa: BLE001
            logger.warning(
                "Deferred audit-result notification to durable outbox after broker error",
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
            try:
                producer.publish(
                    topic=settings.kafka_topic_retry,
                    key=call_id,
                    value={**payload, "retry_attempt": next_attempt, "last_error": str(exc)},
                )
            except Exception as retry_pub_exc:  # noqa: BLE001
                return _send_to_dlq(
                    session,
                    producer,
                    settings,
                    event_id,
                    call_id,
                    payload,
                    next_attempt,
                    type(retry_pub_exc).__name__,
                    str(retry_pub_exc),
                )
            return "RETRIED"

        return _send_to_dlq(
            session, producer, settings, event_id, call_id, payload, next_attempt, type(exc).__name__, str(exc)
        )

    except SQLAlchemyError:
        session.rollback()
        raise

    except Exception as exc:  # noqa: BLE001
        session.rollback()
        next_attempt = retry_attempt + 1
        if next_attempt <= settings.kafka_max_retries:
            backoff_s = compute_retry_backoff_seconds(next_attempt, settings)
            next_retry_at = datetime.now(UTC) + timedelta(seconds=backoff_s)
            if message.topic == settings.kafka_topic_retry and backoff_s > 0:
                # Cap blocking sleep inside loop so unrelated messages are not starved long
                time.sleep(min(backoff_s, 0.5))

            session.add(
                ProcessingFailure(
                    event_id=event_id,
                    call_id=call_id,
                    stage="WORKER_CONSUME",
                    error_type=type(exc).__name__,
                    error_message=str(exc),
                    retry_count=next_attempt,
                    is_dead_letter=False,
                    payload={**payload, "backoff_seconds": backoff_s, "next_retry_at": next_retry_at.isoformat()},
                )
            )
            session.commit()
            try:
                producer.publish(
                    topic=settings.kafka_topic_retry,
                    key=call_id,
                    value={
                        **payload,
                        "retry_attempt": next_attempt,
                        "backoff_seconds": backoff_s,
                        "next_retry_at": next_retry_at.isoformat(),
                        "last_error": str(exc),
                    },
                )
            except Exception as retry_pub_exc:  # noqa: BLE001
                return _send_to_dlq(
                    session,
                    producer,
                    settings,
                    event_id,
                    call_id,
                    payload,
                    next_attempt,
                    type(retry_pub_exc).__name__,
                    str(retry_pub_exc),
                )
            logger.warning(
                "Worker routed failed message to retry topic with exponential backoff",
                extra={
                    "extra_data": {
                        "event_id": event_id,
                        "call_id": call_id,
                        "retry_attempt": next_attempt,
                        "backoff_seconds": backoff_s,
                        "error": str(exc),
                    }
                },
            )
            return "RETRIED"

        return _send_to_dlq(
            session, producer, settings, event_id, call_id, payload, next_attempt, type(exc).__name__, str(exc)
        )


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
    stats = {"PROCESSED": 0, "RETRIED": 0, "DLQ": 0, "DLQ_PERSISTED_ONLY": 0, "DEFERRED": 0}
    blocked_partitions: dict[tuple[str, int], int] = {}
    for _ in range(max_messages):
        msg = consumer.poll_message(timeout_seconds=0.1)
        if msg is None:
            break
        part_key = (msg.topic, msg.partition)
        failed_offset = blocked_partitions.get(part_key)
        if failed_offset is not None and msg.offset > failed_offset:
            consumer.seek_message(
                BrokerMessage(
                    topic=msg.topic,
                    key=msg.key,
                    value=None,
                    partition=msg.partition,
                    offset=failed_offset,
                )
            )
            continue
        try:
            with session_factory() as session:
                outcome = process_broker_message(
                    session=session,
                    message=msg,
                    producer=producer,
                    bundle=bundle,
                    settings=settings,
                    llm_client=llm_client,
                )
        except SQLAlchemyError:
            blocked_partitions[part_key] = msg.offset
            consumer.seek_message(msg)
            raise
        if failed_offset is not None and msg.offset == failed_offset:
            blocked_partitions.pop(part_key, None)
        consumer.commit_message(msg)
        stats[outcome] = stats.get(outcome, 0) + 1
        if outcome == "DEFERRED":
            time.sleep(0.02)
    return stats


def run_worker_loop(
    session_factory: sessionmaker[Session],
    consumer: MessageConsumer,
    producer: MessageProducer,
    bundle: PolicyBundle,
    settings: Settings,
    max_iterations: int | None = None,
) -> None:
    """Continuously poll Kafka topics and commit offsets only after durable persistence."""
    running = True
    blocked_partitions: dict[tuple[str, int], int] = {}

    def _stop(_signum: int, _frame: object) -> None:
        nonlocal running
        running = False

    signal.signal(signal.SIGINT, _stop)
    signal.signal(signal.SIGTERM, _stop)

    logger.info("Starting VoiceGuard audit worker loop")
    iterations = 0
    try:
        while running:
            if max_iterations is not None and iterations >= max_iterations:
                break
            iterations += 1
            try:
                msg = consumer.poll_message(timeout_seconds=0.5)
            except Exception as poll_exc:  # noqa: BLE001
                logger.error("Kafka poll error; retrying", extra={"extra_data": {"error": str(poll_exc)}})
                time.sleep(1.0)
                continue

            if msg is None:
                continue

            part_key = (msg.topic, msg.partition)
            failed_offset = blocked_partitions.get(part_key)
            if failed_offset is not None and msg.offset > failed_offset:
                consumer.seek_message(
                    BrokerMessage(
                        topic=msg.topic,
                        key=msg.key,
                        value=None,
                        partition=msg.partition,
                        offset=failed_offset,
                    )
                )
                continue

            try:
                with session_factory() as session:
                    process_broker_message(
                        session=session,
                        message=msg,
                        producer=producer,
                        bundle=bundle,
                        settings=settings,
                    )
                if failed_offset is not None and msg.offset == failed_offset:
                    blocked_partitions.pop(part_key, None)
                consumer.commit_message(msg)
            except SQLAlchemyError as db_exc:
                blocked_partitions[part_key] = msg.offset
                consumer.seek_message(msg)
                logger.error(
                    "Database unavailable while processing message; sought back partition and skipped commit",
                    extra={
                        "extra_data": {
                            "topic": msg.topic,
                            "partition": msg.partition,
                            "offset": msg.offset,
                            "error": str(db_exc),
                        }
                    },
                )
                time.sleep(0.5)
            except Exception as loop_exc:  # noqa: BLE001
                blocked_partitions[part_key] = msg.offset
                consumer.seek_message(msg)
                logger.error(
                    "Unhandled worker loop error; sought back partition and keeping worker alive",
                    extra={
                        "extra_data": {
                            "topic": msg.topic,
                            "partition": msg.partition,
                            "offset": msg.offset,
                            "error": str(loop_exc),
                        }
                    },
                )
                time.sleep(0.5)
    finally:
        consumer.close()


def main() -> None:
    settings = get_settings()
    configure_logging(settings.log_level)
    engine = create_db_engine(settings)
    run_migrations(settings.database_url)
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
