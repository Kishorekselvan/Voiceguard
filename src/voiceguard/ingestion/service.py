"""Transactional transcript event normalization, validation, intake, and outbox creation."""

import hashlib
import json
from dataclasses import dataclass

from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from voiceguard.config import Settings
from voiceguard.database.models import Call, OutboxEvent, TranscriptEvent
from voiceguard.observability.logging import get_logger
from voiceguard.schemas.events import TranscriptEventAck, TranscriptEventIn

logger = get_logger(__name__)


class DuplicateConflictError(Exception):
    """Raised when an existing event_id or (call_id, sequence_number) conflicts with new payload."""


def compute_payload_hash(event: TranscriptEventIn) -> str:
    """Compute deterministic SHA-256 hash of canonical event fields for idempotency checks."""
    canonical = json.dumps(
        {
            "event_id": event.event_id,
            "call_id": event.call_id,
            "agent_id": event.agent_id,
            "timestamp": event.timestamp.isoformat(),
            "sequence_number": event.sequence_number,
            "speaker": event.speaker.value,
            "text": event.text.strip(),
            "metadata": event.metadata,
        },
        sort_keys=True,
        separators=(",", ":"),
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def normalize_event(event: TranscriptEventIn) -> TranscriptEventIn:
    """Normalize whitespace and timestamps while preserving original character offsets."""
    # Collapse only leading/trailing whitespace so internal character offsets remain predictable.
    cleaned_text = event.text.strip()
    return event.model_copy(update={"text": cleaned_text})


@dataclass
class IngestResult:
    ack: TranscriptEventAck
    created: bool


def ingest_transcript_event(
    session: Session,
    raw_event: TranscriptEventIn,
    settings: Settings,
) -> IngestResult:
    """Persist Call, TranscriptEvent, and OutboxEvent in one atomic DB transaction."""
    event = normalize_event(raw_event)
    payload_hash = compute_payload_hash(event)

    # Fast-path idempotency check by event_id
    existing = session.execute(
        select(TranscriptEvent).where(TranscriptEvent.event_id == event.event_id)
    ).scalar_one_or_none()
    if existing is not None:
        if existing.payload_hash != payload_hash:
            raise DuplicateConflictError(f"Conflicting payload received for existing event_id '{event.event_id}'")
        existing_outbox = session.execute(
            select(OutboxEvent).where(OutboxEvent.event_id == event.event_id)
        ).scalar_one_or_none()
        return IngestResult(
            ack=TranscriptEventAck(
                event_id=existing.event_id,
                call_id=existing.call_id,
                sequence_number=existing.sequence_number,
                status=existing.processing_status,
                duplicate=True,
                outbox_id=existing_outbox.outbox_id if existing_outbox else None,
            ),
            created=False,
        )

    # Check if sequence_number already exists for this call_id with a different event_id
    seq_existing = session.execute(
        select(TranscriptEvent).where(
            TranscriptEvent.call_id == event.call_id,
            TranscriptEvent.sequence_number == event.sequence_number,
        )
    ).scalar_one_or_none()
    if seq_existing is not None:
        if seq_existing.event_id == event.event_id:
            if seq_existing.payload_hash != payload_hash:
                raise DuplicateConflictError(
                    f"Conflicting payload received for existing event_id '{event.event_id}'"
                )
            existing_outbox = session.execute(
                select(OutboxEvent).where(OutboxEvent.event_id == event.event_id)
            ).scalar_one_or_none()
            return IngestResult(
                ack=TranscriptEventAck(
                    event_id=seq_existing.event_id,
                    call_id=seq_existing.call_id,
                    sequence_number=seq_existing.sequence_number,
                    status=seq_existing.processing_status,
                    duplicate=True,
                    outbox_id=existing_outbox.outbox_id if existing_outbox else None,
                ),
                created=False,
            )
        raise DuplicateConflictError(
            f"Sequence number {event.sequence_number} already exists for call '{event.call_id}' "
            f"(existing event_id='{seq_existing.event_id}')"
        )

    try:
        is_postgres = session.bind is not None and session.bind.dialect.name == "postgresql"
        if is_postgres:
            # Serialize first-time Call creation + TranscriptEvent insertion per call_id
            # so concurrent identical deliveries never race on calls_pkey -> false 409.
            session.execute(
                pg_insert(Call)
                .values(
                    call_id=event.call_id,
                    agent_id=event.agent_id,
                    status="PENDING",
                    last_processed_sequence=0,
                    metadata_json=event.metadata,
                )
                .on_conflict_do_nothing(index_elements=["call_id"])
            )
            call = session.execute(
                select(Call).where(Call.call_id == event.call_id).with_for_update()
            ).scalar_one()

            # Re-check idempotency and sequence uniqueness inside the Call row lock
            locked_existing = session.execute(
                select(TranscriptEvent).where(TranscriptEvent.event_id == event.event_id)
            ).scalar_one_or_none()
            if locked_existing is not None:
                if locked_existing.payload_hash != payload_hash:
                    session.rollback()
                    raise DuplicateConflictError(
                        f"Conflicting payload received for existing event_id '{event.event_id}'"
                    )
                existing_outbox = session.execute(
                    select(OutboxEvent).where(OutboxEvent.event_id == event.event_id)
                ).scalar_one_or_none()
                session.rollback()
                return IngestResult(
                    ack=TranscriptEventAck(
                        event_id=locked_existing.event_id,
                        call_id=locked_existing.call_id,
                        sequence_number=locked_existing.sequence_number,
                        status=locked_existing.processing_status,
                        duplicate=True,
                        outbox_id=existing_outbox.outbox_id if existing_outbox else None,
                    ),
                    created=False,
                )

            locked_seq = session.execute(
                select(TranscriptEvent).where(
                    TranscriptEvent.call_id == event.call_id,
                    TranscriptEvent.sequence_number == event.sequence_number,
                )
            ).scalar_one_or_none()
            if locked_seq is not None:
                session.rollback()
                raise DuplicateConflictError(
                    f"Sequence number {event.sequence_number} already exists for call '{event.call_id}' "
                    f"(existing event_id='{locked_seq.event_id}')"
                )
        else:
            call = session.get(Call, event.call_id)
            if call is None:
                call = Call(
                    call_id=event.call_id,
                    agent_id=event.agent_id,
                    status="PENDING",
                    last_processed_sequence=0,
                    metadata_json=event.metadata,
                )
                session.add(call)
                session.flush()

        db_event = TranscriptEvent(
            event_id=event.event_id,
            call_id=event.call_id,
            agent_id=event.agent_id,
            sequence_number=event.sequence_number,
            speaker=event.speaker.value,
            text=event.text,
            event_timestamp=event.timestamp,
            metadata_json=event.metadata,
            payload_hash=payload_hash,
            processing_status="ACCEPTED",
        )
        session.add(db_event)
        session.flush()

        outbox_payload = {
            "event_id": event.event_id,
            "call_id": event.call_id,
            "agent_id": event.agent_id,
            "timestamp": event.timestamp.isoformat(),
            "sequence_number": event.sequence_number,
            "speaker": event.speaker.value,
            "text": event.text,
            "metadata": event.metadata,
            "retry_attempt": 0,
        }
        outbox = OutboxEvent(
            event_id=event.event_id,
            aggregate_id=event.call_id,
            topic=settings.kafka_topic_call_events,
            partition_key=event.call_id,
            payload=outbox_payload,
            status="PENDING",
        )
        session.add(outbox)
        session.commit()

        logger.info(
            "Accepted transcript event into transactional outbox",
            extra={
                "extra_data": {
                    "event_id": event.event_id,
                    "call_id": event.call_id,
                    "sequence_number": event.sequence_number,
                    "speaker": event.speaker.value,
                    "outbox_id": outbox.outbox_id,
                }
            },
        )
        return IngestResult(
            ack=TranscriptEventAck(
                event_id=event.event_id,
                call_id=event.call_id,
                sequence_number=event.sequence_number,
                status="ACCEPTED",
                duplicate=False,
                outbox_id=outbox.outbox_id,
            ),
            created=True,
        )
    except IntegrityError as exc:
        session.rollback()
        # Race condition on concurrent identical event_id delivery
        existing = session.execute(
            select(TranscriptEvent).where(TranscriptEvent.event_id == event.event_id)
        ).scalar_one_or_none()
        if existing is not None and existing.payload_hash == payload_hash:
            existing_outbox = session.execute(
                select(OutboxEvent).where(OutboxEvent.event_id == event.event_id)
            ).scalar_one_or_none()
            return IngestResult(
                ack=TranscriptEventAck(
                    event_id=existing.event_id,
                    call_id=existing.call_id,
                    sequence_number=existing.sequence_number,
                    status=existing.processing_status,
                    duplicate=True,
                    outbox_id=existing_outbox.outbox_id if existing_outbox else None,
                ),
                created=False,
            )
        raise DuplicateConflictError(
            f"Integrity conflict while ingesting event '{event.event_id}': {exc.orig}"
        ) from exc
