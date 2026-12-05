"""Durable unlimited-item batch ingestion service with incremental NDJSON streaming."""

from __future__ import annotations

import json
from collections.abc import AsyncIterator
from datetime import UTC, datetime
from typing import Any
from uuid import uuid4

from pydantic import ValidationError
from sqlalchemy import func, select, update
from sqlalchemy.orm import Session

from voiceguard.config import Settings
from voiceguard.database.models import BatchItem, BatchJob
from voiceguard.schemas.events import (
    BatchBulkImportOut,
    BatchCreateOut,
    BatchItemAddOut,
    BatchItemOut,
    BatchItemStatus,
    BatchRetryOut,
    BatchStatus,
    BatchStatusOut,
    PaginatedBatchItemsOut,
    TranscriptEventIn,
)


class BatchNotFoundError(Exception):
    pass


class BatchStateConflictError(Exception):
    pass


def _utc_now() -> datetime:
    return datetime.now(UTC)


def _get_batch_or_raise(db: Session, batch_id: str) -> BatchJob:
    job = db.get(BatchJob, batch_id)
    if job is None:
        raise BatchNotFoundError(f"Batch '{batch_id}' not found")
    return job


def _compute_progress_pct(job: BatchJob) -> float:
    if job.total_received <= 0:
        return 0.0
    terminal = job.accepted_count + job.rejected_count + job.failed_count
    return round(min(100.0, (terminal / job.total_received) * 100.0), 2)


def to_batch_status_out(job: BatchJob) -> BatchStatusOut:
    return BatchStatusOut(
        batch_id=job.batch_id,
        status=BatchStatus(job.status),
        source_type=job.source_type,
        total_received=job.total_received,
        validated_count=job.validated_count,
        queued_count=job.queued_count,
        processing_count=job.processing_count,
        accepted_count=job.accepted_count,
        duplicate_count=job.duplicate_count,
        rejected_count=job.rejected_count,
        failed_count=job.failed_count,
        retryable_count=job.retryable_count,
        progress_pct=_compute_progress_pct(job),
        created_at=job.created_at,
        finalized_at=job.finalized_at,
        completed_at=job.completed_at,
        updated_at=job.updated_at,
    )


def create_batch_job(db: Session, *, created_by: str = "ingest", source_type: str = "API") -> BatchCreateOut:
    job = BatchJob(
        batch_id=str(uuid4()),
        status=BatchStatus.CREATED.value,
        source_type=source_type,
        created_by=created_by,
    )
    db.add(job)
    db.commit()
    db.refresh(job)
    return BatchCreateOut(
        batch_id=job.batch_id,
        status=BatchStatus(job.status),
        source_type=job.source_type,
        created_at=job.created_at,
    )


def _next_item_index(db: Session, batch_id: str) -> int:
    max_idx = db.execute(
        select(func.coalesce(func.max(BatchItem.item_index), 0)).where(BatchItem.batch_id == batch_id)
    ).scalar_one()
    return int(max_idx) + 1


def _build_batch_item(
    batch_id: str,
    item_index: int,
    raw_obj: Any,
    source_line: int | None,
    existing_event_ids: set[str],
) -> BatchItem:
    if not isinstance(raw_obj, dict):
        return BatchItem(
            batch_item_id=str(uuid4()),
            batch_id=batch_id,
            item_index=item_index,
            source_line=source_line,
            status=BatchItemStatus.REJECTED.value,
            error_message="Item must be a JSON object.",
            raw_excerpt=str(raw_obj)[:300],
        )

    raw_event_id = str(raw_obj.get("event_id")).strip() if raw_obj.get("event_id") is not None else None
    raw_call_id = str(raw_obj.get("call_id")).strip() if raw_obj.get("call_id") is not None else None

    try:
        validated = TranscriptEventIn.model_validate(raw_obj)
    except ValidationError as exc:
        return BatchItem(
            batch_item_id=str(uuid4()),
            batch_id=batch_id,
            item_index=item_index,
            source_line=source_line,
            event_id=raw_event_id[:128] if raw_event_id else None,
            call_id=raw_call_id[:128] if raw_call_id else None,
            status=BatchItemStatus.REJECTED.value,
            error_message=str(exc),
            raw_excerpt=str(raw_obj.get("text", ""))[:300] or None,
        )

    is_dup_in_batch = validated.event_id in existing_event_ids
    existing_event_ids.add(validated.event_id)

    return BatchItem(
        batch_item_id=str(uuid4()),
        batch_id=batch_id,
        item_index=item_index,
        source_line=source_line,
        event_id=validated.event_id,
        call_id=validated.call_id,
        status=BatchItemStatus.VALIDATED.value,
        duplicate=is_dup_in_batch,
        payload=validated.model_dump(mode="json"),
        raw_excerpt=validated.text[:300],
    )


def add_single_batch_item(
    db: Session,
    batch_id: str,
    raw_item: dict[str, Any],
    *,
    source_line: int | None = None,
) -> BatchItemAddOut:
    job = _get_batch_or_raise(db, batch_id)
    if job.status not in (BatchStatus.CREATED.value, BatchStatus.RECEIVING.value, BatchStatus.READY.value):
        raise BatchStateConflictError(f"Cannot add items to batch in status '{job.status}'.")

    next_idx = _next_item_index(db, batch_id)
    existing_ids: set[str] = set()
    raw_eid = raw_item.get("event_id") if isinstance(raw_item, dict) else None
    if isinstance(raw_eid, str) and raw_eid.strip():
        found = db.execute(
            select(BatchItem.event_id).where(BatchItem.batch_id == batch_id, BatchItem.event_id == raw_eid.strip())
        ).first()
        if found:
            existing_ids.add(raw_eid.strip())

    item = _build_batch_item(batch_id, next_idx, raw_item, source_line, existing_ids)
    db.add(item)
    job.status = BatchStatus.RECEIVING.value
    db.flush()
    reconcile_batch_job_counts(db, batch_id)
    db.commit()
    db.refresh(item)
    return BatchItemAddOut(
        batch_item_id=item.batch_item_id,
        batch_id=item.batch_id,
        item_index=item.item_index,
        source_line=item.source_line,
        event_id=item.event_id,
        call_id=item.call_id,
        status=BatchItemStatus(item.status),
        duplicate=item.duplicate,
        error_message=item.error_message,
    )


async def stream_bulk_batch_items(
    db: Session,
    batch_id: str,
    byte_stream: AsyncIterator[bytes],
    settings: Settings,
) -> BatchBulkImportOut:
    job = _get_batch_or_raise(db, batch_id)
    if job.status not in (BatchStatus.CREATED.value, BatchStatus.RECEIVING.value, BatchStatus.READY.value):
        raise BatchStateConflictError(f"Cannot stream items into batch in status '{job.status}'.")

    job.status = BatchStatus.RECEIVING.value
    db.commit()

    next_idx = _next_item_index(db, batch_id)
    flush_size = max(1, settings.batch_stream_flush_size)
    max_line_bytes = max(1024, settings.batch_max_line_bytes)

    buffer = bytearray()
    line_no = 0
    lines_processed = 0
    validated_count = 0
    duplicates_count = 0
    rejected_count = 0
    sample_errors: list[dict[str, Any]] = []
    pending_items: list[BatchItem] = []
    seen_event_ids: set[str] = set()

    def _flush() -> None:
        nonlocal pending_items
        if not pending_items:
            return
        db.add_all(pending_items)
        db.flush()
        reconcile_batch_job_counts(db, batch_id)
        db.commit()
        pending_items = []

    def _process_line(raw_bytes: bytes) -> None:
        nonlocal next_idx, lines_processed, validated_count, duplicates_count, rejected_count
        line_no_curr = line_no
        stripped = raw_bytes.strip()
        if not stripped:
            return
        lines_processed += 1

        if len(raw_bytes) > max_line_bytes:
            rejected_count += 1
            err_msg = f"Line exceeds max line limit ({len(raw_bytes)} > {max_line_bytes} bytes)."
            if len(sample_errors) < 25:
                sample_errors.append({"line": line_no_curr, "error": err_msg})
            pending_items.append(
                BatchItem(
                    batch_item_id=str(uuid4()),
                    batch_id=batch_id,
                    item_index=next_idx,
                    source_line=line_no_curr,
                    status=BatchItemStatus.REJECTED.value,
                    error_message=err_msg,
                )
            )
            next_idx += 1
            return

        try:
            text_line = stripped.decode("utf-8")
            parsed = json.loads(text_line)
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            rejected_count += 1
            err_msg = f"Malformed JSON/UTF-8 on line {line_no_curr}: {exc}"
            if len(sample_errors) < 25:
                sample_errors.append({"line": line_no_curr, "error": err_msg})
            pending_items.append(
                BatchItem(
                    batch_item_id=str(uuid4()),
                    batch_id=batch_id,
                    item_index=next_idx,
                    source_line=line_no_curr,
                    status=BatchItemStatus.REJECTED.value,
                    error_message=err_msg,
                    raw_excerpt=stripped.decode("utf-8", errors="replace")[:300],
                )
            )
            next_idx += 1
            return

        item = _build_batch_item(batch_id, next_idx, parsed, line_no_curr, seen_event_ids)
        next_idx += 1
        if item.status == BatchItemStatus.REJECTED.value:
            rejected_count += 1
            if len(sample_errors) < 25:
                sample_errors.append(
                    {"line": line_no_curr, "event_id": item.event_id, "error": item.error_message}
                )
        else:
            validated_count += 1
            if item.duplicate:
                duplicates_count += 1
        pending_items.append(item)

    async for chunk in byte_stream:
        if not chunk:
            continue
        buffer.extend(chunk)
        while True:
            nl_idx = buffer.find(b"\n")
            if nl_idx == -1:
                break
            line_bytes = bytes(buffer[:nl_idx])
            del buffer[: nl_idx + 1]
            line_no += 1
            _process_line(line_bytes)
            if len(pending_items) >= flush_size:
                _flush()

    if buffer.strip():
        line_no += 1
        _process_line(bytes(buffer))
    _flush()

    job = _get_batch_or_raise(db, batch_id)
    reconcile_batch_job_counts(db, batch_id)
    db.commit()
    db.refresh(job)

    return BatchBulkImportOut(
        batch_id=batch_id,
        lines_processed=lines_processed,
        validated=validated_count,
        duplicates=duplicates_count,
        rejected=rejected_count,
        total_received=job.total_received,
        sample_errors=sample_errors,
    )


def reconcile_batch_job_counts(db: Session, batch_id: str) -> BatchJob:
    job = _get_batch_or_raise(db, batch_id)
    rows = db.execute(
        select(BatchItem.status, func.count(BatchItem.batch_item_id))
        .where(BatchItem.batch_id == batch_id)
        .group_by(BatchItem.status)
    ).all()
    counts = {str(st): int(cnt) for st, cnt in rows}
    dup_cnt = int(
        db.execute(
            select(func.count(BatchItem.batch_item_id)).where(
                BatchItem.batch_id == batch_id, BatchItem.duplicate.is_(True)
            )
        ).scalar_one()
    )
    retryable_cnt = int(
        db.execute(
            select(func.count(BatchItem.batch_item_id)).where(
                BatchItem.batch_id == batch_id,
                BatchItem.retryable.is_(True),
                BatchItem.status.in_([BatchItemStatus.FAILED.value, BatchItemStatus.RETRY_PENDING.value]),
            )
        ).scalar_one()
    )

    total_received = sum(counts.values())
    job.total_received = total_received
    job.validated_count = counts.get(BatchItemStatus.VALIDATED.value, 0)
    job.queued_count = counts.get(BatchItemStatus.QUEUED.value, 0)
    job.processing_count = counts.get(BatchItemStatus.INGESTING.value, 0) + counts.get(
        BatchItemStatus.VALIDATING.value, 0
    )
    job.accepted_count = counts.get(BatchItemStatus.ACCEPTED.value, 0)
    job.duplicate_count = dup_cnt
    job.rejected_count = counts.get(BatchItemStatus.REJECTED.value, 0)
    job.failed_count = counts.get(BatchItemStatus.FAILED.value, 0) + counts.get(
        BatchItemStatus.RETRY_PENDING.value, 0
    )
    job.retryable_count = retryable_cnt
    job.updated_at = _utc_now()

    if job.finalized_at is not None and job.status != BatchStatus.CANCELLED.value:
        if job.queued_count == 0 and job.processing_count == 0 and retryable_cnt == 0:
            if job.rejected_count > 0 or job.failed_count > 0:
                job.status = BatchStatus.COMPLETED_WITH_ERRORS.value
            else:
                job.status = BatchStatus.COMPLETED.value
            if job.completed_at is None:
                job.completed_at = _utc_now()
        elif job.processing_count > 0 or job.accepted_count > 0:
            job.status = BatchStatus.PROCESSING.value
        else:
            job.status = BatchStatus.QUEUED.value

    return job


def finalize_batch_job(db: Session, batch_id: str) -> BatchStatusOut:
    job = _get_batch_or_raise(db, batch_id)
    if job.status in (
        BatchStatus.QUEUED.value,
        BatchStatus.PROCESSING.value,
        BatchStatus.COMPLETED.value,
        BatchStatus.COMPLETED_WITH_ERRORS.value,
    ):
        return to_batch_status_out(job)

    if job.status == BatchStatus.CANCELLED.value:
        raise BatchStateConflictError(f"Batch '{batch_id}' is cancelled and cannot be finalized.")

    now = _utc_now()
    db.execute(
        update(BatchItem)
        .where(BatchItem.batch_id == batch_id, BatchItem.status == BatchItemStatus.VALIDATED.value)
        .values(status=BatchItemStatus.QUEUED.value, updated_at=now)
    )
    job.finalized_at = now
    job.status = BatchStatus.QUEUED.value
    reconcile_batch_job_counts(db, batch_id)
    db.commit()
    db.refresh(job)
    return to_batch_status_out(job)


def get_batch_status(db: Session, batch_id: str) -> BatchStatusOut:
    job = reconcile_batch_job_counts(db, batch_id)
    db.commit()
    db.refresh(job)
    return to_batch_status_out(job)


def list_batch_items(
    db: Session,
    batch_id: str,
    *,
    after_index: int = 0,
    limit: int = 50,
    status_filter: str | None = None,
    call_id: str | None = None,
) -> PaginatedBatchItemsOut:
    _get_batch_or_raise(db, batch_id)
    stmt = (
        select(BatchItem)
        .where(BatchItem.batch_id == batch_id, BatchItem.item_index > after_index)
        .order_by(BatchItem.item_index.asc())
    )
    if status_filter:
        stmt = stmt.where(BatchItem.status == status_filter)
    if call_id:
        stmt = stmt.where(BatchItem.call_id == call_id)

    rows = db.execute(stmt.limit(limit + 1)).scalars().all()
    has_more = len(rows) > limit
    page = rows[:limit]
    next_after = page[-1].item_index if has_more and page else None

    return PaginatedBatchItemsOut(
        batch_id=batch_id,
        limit=limit,
        after_index=after_index,
        next_after_index=next_after,
        has_more=has_more,
        items=[
            BatchItemOut(
                batch_item_id=item.batch_item_id,
                batch_id=item.batch_id,
                item_index=item.item_index,
                source_line=item.source_line,
                event_id=item.event_id,
                call_id=item.call_id,
                status=BatchItemStatus(item.status),
                duplicate=item.duplicate,
                retry_count=item.retry_count,
                retryable=item.retryable,
                text_preview=item.raw_excerpt,
                error_message=item.error_message,
                outbox_id=item.outbox_id,
                created_at=item.created_at,
                updated_at=item.updated_at,
            )
            for item in page
        ],
    )


def retry_failed_batch_items(db: Session, batch_id: str) -> BatchRetryOut:
    job = _get_batch_or_raise(db, batch_id)
    now = _utc_now()
    res = db.execute(
        update(BatchItem)
        .where(
            BatchItem.batch_id == batch_id,
            BatchItem.retryable.is_(True),
            BatchItem.status.in_([BatchItemStatus.FAILED.value, BatchItemStatus.RETRY_PENDING.value]),
        )
        .values(status=BatchItemStatus.QUEUED.value, retryable=False, updated_at=now)
    )
    retried = int(res.rowcount or 0)
    if retried > 0:
        job.completed_at = None
        job.status = BatchStatus.QUEUED.value
    reconcile_batch_job_counts(db, batch_id)
    db.commit()
    db.refresh(job)
    return BatchRetryOut(
        batch_id=batch_id,
        retried_count=retried,
        status=BatchStatus(job.status),
    )
