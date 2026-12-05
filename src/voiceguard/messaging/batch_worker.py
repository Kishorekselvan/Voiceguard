"""Durable background worker processing queued BatchItems in bounded chunks."""

from __future__ import annotations

import signal
import sys
import time
from datetime import UTC, datetime

from pydantic import ValidationError
from sqlalchemy import select
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import sessionmaker

from voiceguard.config import Settings, get_settings
from voiceguard.database.models import BatchItem
from voiceguard.database.session import create_db_engine, create_session_factory, run_migrations
from voiceguard.ingestion.batch_service import reconcile_batch_job_counts
from voiceguard.ingestion.service import AgentMismatchError, DuplicateConflictError, ingest_transcript_event
from voiceguard.observability.logging import configure_logging, get_logger
from voiceguard.schemas.events import BatchItemStatus, TranscriptEventIn

logger = get_logger(__name__)
_RUNNING = True


def _handle_sig(_signum, _frame) -> None:
    global _RUNNING
    _RUNNING = False


def process_batch_chunk(session_factory: sessionmaker, settings: Settings) -> int:
    """Claim and process a bounded window of QUEUED batch items."""
    chunk_size = max(1, settings.batch_worker_chunk_size)
    claimed_ids: list[str] = []

    with session_factory() as db:
        stmt = (
            select(BatchItem)
            .where(BatchItem.status == BatchItemStatus.QUEUED.value)
            .order_by(BatchItem.created_at.asc(), BatchItem.item_index.asc())
            .limit(chunk_size)
        )
        if db.bind is not None and db.bind.dialect.name == "postgresql":
            stmt = stmt.with_for_update(skip_locked=True)

        items = db.execute(stmt).scalars().all()
        if not items:
            return 0

        now = datetime.now(UTC)
        for item in items:
            item.status = BatchItemStatus.INGESTING.value
            item.updated_at = now
            claimed_ids.append(item.batch_item_id)
        db.commit()

    affected_batches: set[str] = set()
    for item_id in claimed_ids:
        with session_factory() as db:
            item = db.get(BatchItem, item_id)
            if item is None:
                continue
            affected_batches.add(item.batch_id)
            try:
                ev_in = TranscriptEventIn.model_validate(item.payload)
                res = ingest_transcript_event(db, ev_in, settings)
                item.status = BatchItemStatus.ACCEPTED.value
                item.duplicate = res.ack.duplicate
                item.outbox_id = res.ack.outbox_id
                item.error_message = None
                item.retryable = False
                item.updated_at = datetime.now(UTC)
                db.commit()
            except (ValidationError, DuplicateConflictError, AgentMismatchError) as exc:
                db.rollback()
                item = db.get(BatchItem, item_id)
                if item is not None:
                    item.status = BatchItemStatus.REJECTED.value
                    item.retryable = False
                    item.error_message = str(exc)
                    item.updated_at = datetime.now(UTC)
                    db.commit()
            except SQLAlchemyError as exc:
                db.rollback()
                item = db.get(BatchItem, item_id)
                if item is not None:
                    item.retry_count += 1
                    item.status = BatchItemStatus.RETRY_PENDING.value
                    item.retryable = True
                    item.error_message = f"Transient DB error: {exc}"
                    item.updated_at = datetime.now(UTC)
                    db.commit()

    if affected_batches:
        with session_factory() as db:
            for bid in affected_batches:
                reconcile_batch_job_counts(db, bid)
            db.commit()

    return len(claimed_ids)


def main() -> None:
    signal.signal(signal.SIGINT, _handle_sig)
    signal.signal(signal.SIGTERM, _handle_sig)

    settings = get_settings()
    configure_logging(settings.log_level)
    if ":memory:" not in settings.database_url:
        run_migrations(settings.database_url)
    engine = create_db_engine(settings)
    session_factory = create_session_factory(engine)

    logger.info(
        "Batch ingestion worker started",
        extra={"extra_data": {"chunk_size": settings.batch_worker_chunk_size}},
    )
    try:
        while _RUNNING:
            processed = process_batch_chunk(session_factory, settings)
            if processed == 0:
                time.sleep(settings.batch_worker_poll_interval_seconds)
    finally:
        engine.dispose()
        logger.info("Batch ingestion worker stopped")


if __name__ == "__main__":
    main()
    sys.exit(0)
