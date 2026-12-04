"""Transactional outbox publisher with lease tokens, expired-lease recovery, and audit-result delivery."""

import argparse
import os
import signal
import time
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import uuid4

from sqlalchemy import or_, select, update
from sqlalchemy.orm import Session, sessionmaker

from voiceguard.config import Settings, get_settings
from voiceguard.database.models import (
    AuditResultOutbox,
    OutboxEvent,
    ProcessingFailure,
    TranscriptEvent,
)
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


def _publish_outbox_model_batch(
    session: Session,
    model_cls: type[OutboxEvent] | type[AuditResultOutbox],
    producer: MessageProducer,
    settings: Settings,
    now: datetime | None = None,
    publisher_id: str | None = None,
    mark_transcript_published: bool = False,
    statuses: tuple[str, ...] | None = None,
) -> int:
    current_time = now or datetime.now(UTC)
    lease_seconds = getattr(settings, "outbox_lease_seconds", OUTBOX_LEASE_SECONDS)
    lease_cutoff = current_time - timedelta(seconds=lease_seconds)
    worker_tag = publisher_id or f"outbox-{os.getpid()}"
    target_statuses = statuses or OUTBOX_DUE_STATUSES

    stmt = (
        select(model_cls)
        .where(
            or_(
                (model_cls.status.in_(target_statuses)) & (model_cls.next_attempt_at <= current_time),
                (model_cls.status == "PUBLISHING") & (model_cls.locked_at <= lease_cutoff),
            )
        )
        .order_by(model_cls.created_at.asc())
        .limit(settings.outbox_batch_size)
    )
    if session.bind is not None and session.bind.dialect.name == "postgresql":
        stmt = stmt.with_for_update(skip_locked=True)

    claimed = list(session.execute(stmt).scalars().all())
    if not claimed:
        return 0

    claimed_tokens: list[tuple[Any, str]] = []
    for ob in claimed:
        tok = uuid4().hex
        ob.status = "PUBLISHING"
        ob.locked_at = current_time
        ob.locked_by = worker_tag
        ob.lease_token = tok
        claimed_tokens.append((ob, tok))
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
    for (outbox, tok), err in zip(claimed_tokens, errors, strict=True):
        if err is None:
            # Ownership-protected update: a stale publisher CANNOT overwrite a reclaimed lease!
            res = session.execute(
                update(model_cls)
                .where(
                    model_cls.outbox_id == outbox.outbox_id,
                    model_cls.status == "PUBLISHING",
                    model_cls.lease_token == tok,
                )
                .values(
                    status="PUBLISHED",
                    published_at=done_time,
                    locked_at=None,
                    locked_by=None,
                    lease_token=None,
                    last_error=None,
                )
            )
            if res.rowcount == 0:
                logger.warning(
                    "Skipped stale outbox completion after lease reclamation",
                    extra={"extra_data": {"outbox_id": outbox.outbox_id, "publisher_id": worker_tag}},
                )
                continue

            if mark_transcript_published:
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
            next_retry = outbox.retry_count + 1
            backoff_ms = settings.kafka_retry_backoff_ms * (2 ** min(next_retry, 5))
            next_attempt = done_time + timedelta(milliseconds=backoff_ms)
            exhausted = next_retry >= settings.outbox_max_retries
            new_status = "RECOVERABLE_FAILURE" if exhausted else "RETRY_PENDING"

            res = session.execute(
                update(model_cls)
                .where(
                    model_cls.outbox_id == outbox.outbox_id,
                    model_cls.status == "PUBLISHING",
                    model_cls.lease_token == tok,
                )
                .values(
                    status=new_status,
                    retry_count=next_retry,
                    last_error=err,
                    next_attempt_at=next_attempt,
                    locked_at=None,
                    locked_by=None,
                    lease_token=None,
                )
            )
            if res.rowcount == 0:
                continue

            call_id = outbox.aggregate_id if hasattr(outbox, "aggregate_id") else outbox.call_id
            stage_name = "OUTBOX_PUBLISH" if mark_transcript_published else "AUDIT_RESULT_OUTBOX"
            session.add(
                ProcessingFailure(
                    event_id=outbox.event_id,
                    call_id=call_id,
                    stage=stage_name,
                    error_type="KafkaPublishError",
                    error_message=err,
                    retry_count=next_retry,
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
                        "status": new_status,
                        "retry_count": next_retry,
                        "error": err,
                    }
                },
            )

    session.commit()
    return published_count


def publish_pending_outbox_batch(
    session: Session,
    producer: MessageProducer,
    settings: Settings,
    now: datetime | None = None,
    publisher_id: str | None = None,
    statuses: tuple[str, ...] | None = None,
) -> int:
    """Claim due intake outbox records with lease tokens and publish to Kafka."""
    return _publish_outbox_model_batch(
        session=session,
        model_cls=OutboxEvent,
        producer=producer,
        settings=settings,
        now=now,
        publisher_id=publisher_id,
        mark_transcript_published=True,
        statuses=statuses,
    )


def publish_pending_audit_result_outbox_batch(
    session: Session,
    producer: MessageProducer,
    settings: Settings,
    now: datetime | None = None,
    publisher_id: str | None = None,
) -> int:
    """Claim due AuditResultOutbox records with lease tokens and publish notifications to Kafka."""
    return _publish_outbox_model_batch(
        session=session,
        model_cls=AuditResultOutbox,
        producer=producer,
        settings=settings,
        now=now,
        publisher_id=publisher_id,
        mark_transcript_published=False,
    )


def _recover_table_events(
    session: Session,
    model_cls: type[OutboxEvent] | type[AuditResultOutbox],
    include_dead_letter: bool,
    current_time: datetime,
    lease_seconds: int,
) -> int:
    lease_cutoff = current_time - timedelta(seconds=lease_seconds)
    terminal_statuses = ["RECOVERABLE_FAILURE", "FAILED"]
    if include_dead_letter:
        terminal_statuses.append("DEAD_LETTER")

    rows = (
        session.execute(
            select(model_cls).where(
                or_(
                    model_cls.status.in_(terminal_statuses),
                    (model_cls.status == "PUBLISHING")
                    & ((model_cls.locked_at.is_(None)) | (model_cls.locked_at <= lease_cutoff)),
                )
            )
        )
        .scalars()
        .all()
    )
    for row in rows:
        row.status = "PENDING"
        row.retry_count = 0
        row.next_attempt_at = current_time
        row.locked_at = None
        row.locked_by = None
        row.lease_token = None
        row.last_error = None
    return len(rows)


def recover_outbox_events(
    session: Session,
    include_dead_letter: bool = False,
    now: datetime | None = None,
    lease_seconds: int = OUTBOX_LEASE_SECONDS,
) -> int:
    """Requeue RECOVERABLE_FAILURE/FAILED and ONLY genuinely expired PUBLISHING leases."""
    current_time = now or datetime.now(UTC)
    c1 = _recover_table_events(session, OutboxEvent, include_dead_letter, current_time, lease_seconds)
    c2 = _recover_table_events(session, AuditResultOutbox, include_dead_letter, current_time, lease_seconds)
    total = c1 + c2
    if total:
        session.commit()
    logger.info("Recovered expired/failed outbox records to PENDING", extra={"extra_data": {"count": total}})
    return total


def requeue_failed_outbox_records(session: Session) -> int:
    """Backward-compatible alias for recover_outbox_events."""
    return recover_outbox_events(session)


def run_outbox_publisher_loop(
    session_factory: sessionmaker[Session],
    producer: MessageProducer,
    settings: Settings,
) -> None:
    """Continuously poll and publish pending intake & audit-result outbox events."""
    running = True

    def _stop(_signum: int, _frame: object) -> None:
        nonlocal running
        running = False

    signal.signal(signal.SIGINT, _stop)
    signal.signal(signal.SIGTERM, _stop)

    from voiceguard.messaging.ai_worker import publish_pending_ai_review_tasks

    logger.info("Starting VoiceGuard outbox publisher loop")
    while running:
        try:
            with session_factory() as session:
                c_in = publish_pending_outbox_batch(session, producer, settings)
                c_res = publish_pending_audit_result_outbox_batch(session, producer, settings)
                c_ai = publish_pending_ai_review_tasks(session, producer, settings)
            if c_in == 0 and c_res == 0 and c_ai == 0:
                time.sleep(settings.outbox_poll_interval_seconds)
        except Exception as exc:  # noqa: BLE001
            logger.error("Outbox loop iteration error", extra={"extra_data": {"error": str(exc)}})
            time.sleep(1.0)


def main() -> None:
    parser = argparse.ArgumentParser(description="VoiceGuard Outbox Publisher")
    parser.add_argument(
        "--recover", action="store_true", help="Requeue recoverable/expired outbox records and exit"
    )
    args = parser.parse_args()

    settings = get_settings()
    configure_logging(settings.log_level)
    engine = create_db_engine(settings)
    run_migrations(settings.database_url)
    session_factory = create_session_factory(engine)

    if args.recover:
        with session_factory() as session:
            count = recover_outbox_events(session, lease_seconds=settings.outbox_lease_seconds)
        print(f"Recovered {count} outbox event(s) to PENDING.")
        return

    topics = [
        settings.kafka_topic_call_events,
        settings.kafka_topic_audit_results,
        settings.kafka_topic_ai_review,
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
