"""Transactional outbox publisher with leases, bounded retries, and durable recovery."""

import argparse
import os
import signal
import time
from datetime import UTC, datetime, timedelta

from sqlalchemy import or_, select, update
from sqlalchemy.orm import Session, sessionmaker

from voiceguard.config import Settings, get_settings
from voiceguard.database.models import OutboxEvent, ProcessingFailure, TranscriptEvent
from voiceguard.database.session import create_db_engine, create_session_factory, run_migrations
from voiceguard.messaging.kafka_client import (
    ConfluentKafkaProducer,
    MessageProducer,
    ensure_topics_exist,
)
from voiceguard.observability.logging import configure_logging, get_logger

logger = get_logger(__name__)

OUTBOX_DUE_STATUSES = ("PENDING", "RETRY_PENDING")
OUTBOX_LEASE_SECONDS = 30


def publish_pending_outbox_batch(
    session: Session,
    producer: MessageProducer,
    settings: Settings,
    now: datetime | None = None,
    publisher_id: str | None = None,
) -> int:
    """Claim due outbox records with a lease, publish to Kafka, and transition states durably."""
    current_time = now or datetime.now(UTC)
    lease_cutoff = current_time - timedelta(seconds=OUTBOX_LEASE_SECONDS)
    worker_tag = publisher_id or f"outbox-{os.getpid()}"

    stmt = (
        select(OutboxEvent)
        .where(
            or_(
                (OutboxEvent.status.in_(OUTBOX_DUE_STATUSES)) & (OutboxEvent.next_attempt_at <= current_time),
                (OutboxEvent.status == "PUBLISHING") & (OutboxEvent.locked_at <= lease_cutoff),
            )
        )
        .order_by(OutboxEvent.created_at.asc())
        .limit(settings.outbox_batch_size)
    )
    if session.bind is not None and session.bind.dialect.name == "postgresql":
        stmt = stmt.with_for_update(skip_locked=True)

    claimed = list(session.execute(stmt).scalars().all())
    if not claimed:
        return 0

    for ob in claimed:
        ob.status = "PUBLISHING"
        ob.locked_at = current_time
        ob.locked_by = worker_tag
    session.commit()

    published_count = 0
    errors: list[str | None] = []
    if hasattr(producer, "publish_many"):
        batch_items = [(ob.topic, ob.partition_key, ob.payload) for ob in claimed]
        errors = producer.publish_many(batch_items)  # type: ignore[attr-defined]
    else:
        for ob in claimed:
            try:
                producer.publish(topic=ob.topic, key=ob.partition_key, value=ob.payload)
                errors.append(None)
            except Exception as exc:  # noqa: BLE001
                errors.append(str(exc))

    done_time = datetime.now(UTC)
    for outbox, err in zip(claimed, errors, strict=True):
        outbox.locked_at = None
        outbox.locked_by = None
        if err is None:
            outbox.status = "PUBLISHED"
            outbox.published_at = done_time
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
            outbox.next_attempt_at = done_time + timedelta(milliseconds=backoff_ms)

            exhausted = outbox.retry_count >= settings.outbox_max_retries
            outbox.status = "RECOVERABLE_FAILURE" if exhausted else "RETRY_PENDING"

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
                "Outbox publish failed; updated retry/recovery state",
                extra={
                    "extra_data": {
                        "outbox_id": outbox.outbox_id,
                        "event_id": outbox.event_id,
                        "status": outbox.status,
                        "retry_count": outbox.retry_count,
                        "error": err,
                    }
                },
            )

    session.commit()
    return published_count


def recover_outbox_events(session: Session, include_dead_letter: bool = False) -> int:
    """Safely requeue RECOVERABLE_FAILURE (and stale PUBLISHING/FAILED) records for replay."""
    recoverable_statuses = ["RECOVERABLE_FAILURE", "FAILED", "PUBLISHING"]
    if include_dead_letter:
        recoverable_statuses.append("DEAD_LETTER")

    rows = list(
        session.execute(select(OutboxEvent).where(OutboxEvent.status.in_(recoverable_statuses))).scalars().all()
    )
    now = datetime.now(UTC)
    for row in rows:
        row.status = "PENDING"
        row.retry_count = 0
        row.next_attempt_at = now
        row.locked_at = None
        row.locked_by = None
        row.last_error = None
    if rows:
        session.commit()
    logger.info("Recovered outbox records to PENDING", extra={"extra_data": {"count": len(rows)}})
    return len(rows)


def requeue_failed_outbox_records(session: Session) -> int:
    """Backward-compatible alias for recover_outbox_events."""
    return recover_outbox_events(session)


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
    parser = argparse.ArgumentParser(description="VoiceGuard Outbox Publisher")
    parser.add_argument(
        "--recover", action="store_true", help="Requeue recoverable failed outbox records and exit"
    )
    args = parser.parse_args()

    settings = get_settings()
    configure_logging(settings.log_level)
    engine = create_db_engine(settings)
    run_migrations(settings.database_url)
    session_factory = create_session_factory(engine)

    if args.recover:
        with session_factory() as session:
            count = recover_outbox_events(session)
        print(f"Recovered {count} outbox event(s) to PENDING.")
        return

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
