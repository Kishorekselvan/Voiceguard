"""Transactional outbox publisher polling PostgreSQL and publishing to Kafka."""

import signal
import time
from datetime import UTC, datetime, timedelta

from sqlalchemy import select, update
from sqlalchemy.orm import Session, sessionmaker

from voiceguard.config import Settings, get_settings
from voiceguard.database.models import OutboxEvent, ProcessingFailure, TranscriptEvent
from voiceguard.database.session import create_db_engine, create_session_factory, init_db
from voiceguard.messaging.kafka_client import (
    ConfluentKafkaProducer,
    MessageProducer,
    ensure_topics_exist,
)
from voiceguard.observability.logging import configure_logging, get_logger

logger = get_logger(__name__)


def publish_pending_outbox_batch(
    session: Session,
    producer: MessageProducer,
    settings: Settings,
    now: datetime | None = None,
) -> int:
    """Publish due PENDING outbox records to Kafka and update status atomically."""
    current_time = now or datetime.now(UTC)
    stmt = (
        select(OutboxEvent)
        .where(OutboxEvent.status == "PENDING", OutboxEvent.next_attempt_at <= current_time)
        .order_by(OutboxEvent.created_at.asc())
        .limit(settings.outbox_batch_size)
    )
    if session.bind is not None and session.bind.dialect.name == "postgresql":
        stmt = stmt.with_for_update(skip_locked=True)

    pending = list(session.execute(stmt).scalars().all())
    if not pending:
        return 0

    published_count = 0
    errors: list[str | None] = []
    if hasattr(producer, "publish_many"):
        batch_items = [(ob.topic, ob.partition_key, ob.payload) for ob in pending]
        errors = producer.publish_many(batch_items)  # type: ignore[attr-defined]
    else:
        for ob in pending:
            try:
                producer.publish(topic=ob.topic, key=ob.partition_key, value=ob.payload)
                errors.append(None)
            except Exception as exc:  # noqa: BLE001
                errors.append(str(exc))

    for outbox, err in zip(pending, errors, strict=True):
        if err is None:
            outbox.status = "PUBLISHED"
            outbox.published_at = datetime.now(UTC)
            outbox.last_error = None
            session.execute(
                update(TranscriptEvent)
                .where(
                    TranscriptEvent.event_id == outbox.event_id,
                    TranscriptEvent.processing_status == "ACCEPTED",
                )
                .values(processing_status="PUBLISHED")
            )
            published_count += 1
        else:
            outbox.retry_count += 1
            outbox.last_error = err
            backoff_ms = settings.kafka_retry_backoff_ms * (2 ** min(outbox.retry_count, 5))
            outbox.next_attempt_at = datetime.now(UTC) + timedelta(milliseconds=backoff_ms)

            is_dead = outbox.retry_count >= settings.outbox_max_retries
            if is_dead:
                outbox.status = "FAILED"

            session.add(
                ProcessingFailure(
                    event_id=outbox.event_id,
                    call_id=outbox.aggregate_id,
                    stage="OUTBOX_PUBLISH",
                    error_type="KafkaPublishError",
                    error_message=err,
                    retry_count=outbox.retry_count,
                    is_dead_letter=False,
                    payload=outbox.payload,
                )
            )
            logger.warning(
                "Outbox publish failed; scheduled retry",
                extra={
                    "extra_data": {
                        "outbox_id": outbox.outbox_id,
                        "event_id": outbox.event_id,
                        "retry_count": outbox.retry_count,
                        "marked_failed": is_dead,
                        "error": err,
                    }
                },
            )

    session.commit()
    return published_count


def requeue_failed_outbox_records(session: Session) -> int:
    """Recover FAILED outbox records so they can be republished after Kafka restoration."""
    rows = list(session.execute(select(OutboxEvent).where(OutboxEvent.status == "FAILED")).scalars().all())
    for row in rows:
        row.status = "PENDING"
        row.retry_count = 0
        row.next_attempt_at = datetime.now(UTC)
        row.last_error = None
    if rows:
        session.commit()
    return len(rows)


def run_outbox_publisher_loop(
    session_factory: sessionmaker[Session],
    producer: MessageProducer,
    settings: Settings,
) -> None:
    """Continuously poll and publish pending outbox events until SIGTERM/SIGINT."""
    running = True

    def _stop(_signum: int, _frame: object) -> None:
        nonlocal running
        running = False

    signal.signal(signal.SIGINT, _stop)
    signal.signal(signal.SIGTERM, _stop)

    logger.info("Starting VoiceGuard outbox publisher loop")
    while running:
        try:
            with session_factory() as session:
                count = publish_pending_outbox_batch(session, producer, settings)
            if count == 0:
                time.sleep(settings.outbox_poll_interval_seconds)
        except Exception as exc:  # noqa: BLE001
            logger.error("Outbox loop iteration error", extra={"extra_data": {"error": str(exc)}})
            time.sleep(1.0)


def main() -> None:
    settings = get_settings()
    configure_logging(settings.log_level)
    engine = create_db_engine(settings)
    init_db(engine)
    session_factory = create_session_factory(engine)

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
                "Waiting for Kafka broker readiness",
                extra={"extra_data": {"attempt": attempt, "error": str(exc)}},
            )
            time.sleep(2.0)

    producer = ConfluentKafkaProducer(settings.kafka_bootstrap_servers)
    run_outbox_publisher_loop(session_factory, producer, settings)


if __name__ == "__main__":
    main()
