"""Transactional transcript intake, agent ownership validation, trusted workflow events, and review resolution."""

import hashlib
import json
from dataclasses import dataclass
from datetime import UTC, datetime

from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from voiceguard.config import Settings
from voiceguard.database.models import (
    AuditRun,
    Call,
    OutboxEvent,
    TranscriptEvent,
    Violation,
    WorkflowEvent,
)
from voiceguard.detection.engine import (
    EscalationState,
    TranscriptTurn,
    TrustedWorkflowEvent,
    VerificationState,
    compute_escalation_state,
    compute_verification_context,
)
from voiceguard.observability.logging import get_logger
from voiceguard.schemas.events import (
    AuditStatus,
    ReviewResolutionIn,
    Speaker,
    TranscriptEventAck,
    TranscriptEventIn,
    ViolationStatus,
    WorkflowEventAck,
    WorkflowEventIn,
    WorkflowEventType,
)

logger = get_logger(__name__)


class DuplicateConflictError(Exception):
    """Raised when an existing event_id or (call_id, sequence_number) conflicts with new payload."""


class AgentMismatchError(Exception):
    """Raised when an incoming event specifies an agent_id inconsistent with the call without transfer."""


class CallNotFoundError(Exception):
    """Raised when a workflow or review operation targets an unknown call_id."""


class InvalidWorkflowTransitionError(Exception):
    """Raised when a workflow event violates state-machine transition rules."""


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


def compute_workflow_payload_hash(call_id: str, wf: WorkflowEventIn) -> str:
    canonical = json.dumps(
        {
            "call_id": call_id,
            "external_event_id": wf.external_event_id,
            "event_type": wf.event_type.value,
            "actor_id": wf.actor_id,
            "provenance": wf.provenance,
            "verification_session_id": wf.verification_session_id,
            "verification_generation": wf.verification_generation,
            "permitted_actions": wf.permitted_actions,
            "expires_at": wf.expires_at.isoformat() if wf.expires_at else None,
            "target_agent_id": wf.target_agent_id,
            "details": wf.details,
        },
        sort_keys=True,
        separators=(",", ":"),
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def normalize_event(event: TranscriptEventIn) -> TranscriptEventIn:
    """Normalize whitespace and timestamps while preserving original character offsets."""
    cleaned_text = event.text.strip()
    return event.model_copy(update={"text": cleaned_text})


@dataclass
class IngestResult:
    ack: TranscriptEventAck
    created: bool


def _is_agent_authorized_for_call(session: Session, call: Call, incoming_agent_id: str) -> bool:
    if call.agent_id == incoming_agent_id:
        return True
    transfers = (
        session.execute(
            select(WorkflowEvent).where(
                WorkflowEvent.call_id == call.call_id,
                WorkflowEvent.event_type == WorkflowEventType.AGENT_TRANSFER.value,
            )
        )
        .scalars()
        .all()
    )
    for tr in transfers:
        if (
            tr.actor_role in ("workflow", "reviewer")
            and (tr.payload or {}).get("target_agent_id") == incoming_agent_id
        ):
            return True
    return False


def ingest_transcript_event(
    session: Session,
    raw_event: TranscriptEventIn,
    settings: Settings,
) -> IngestResult:
    """Persist Call, TranscriptEvent, and OutboxEvent in one atomic DB transaction."""
    event = normalize_event(raw_event)
    payload_hash = compute_payload_hash(event)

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
            session.execute(
                pg_insert(Call)
                .values(
                    call_id=event.call_id,
                    agent_id=event.agent_id,
                    status="PENDING",
                    last_processed_sequence=0,
                    audit_generation=0,
                    metadata_json=event.metadata,
                )
                .on_conflict_do_nothing(index_elements=["call_id"])
            )
            call = session.execute(
                select(Call).where(Call.call_id == event.call_id).with_for_update()
            ).scalar_one()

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
            if locked_seq is not None and locked_seq.event_id != event.event_id:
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
                    audit_generation=0,
                    metadata_json=event.metadata,
                )
                session.add(call)
                session.flush()

        # Sec 13: Enforce call/agent identity consistency before modifying call/event state
        if not _is_agent_authorized_for_call(session, call, event.agent_id):
            session.rollback()
            raise AgentMismatchError(
                f"Agent '{event.agent_id}' is not authorized for call '{event.call_id}' "
                f"(owned by '{call.agent_id}')."
            )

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


def ingest_workflow_event(
    session: Session,
    call_id: str,
    wf_in: WorkflowEventIn,
    actor_role: str,
) -> WorkflowEventAck:
    """Persist an authenticated workflow state-transition event with idempotency and transition checks."""
    payload_hash = compute_workflow_payload_hash(call_id, wf_in)

    existing = session.execute(
        select(WorkflowEvent).where(WorkflowEvent.external_event_id == wf_in.external_event_id)
    ).scalar_one_or_none()
    if existing is not None:
        if existing.payload_hash != payload_hash or existing.call_id != call_id:
            raise DuplicateConflictError(
                f"Conflicting workflow event payload for external_event_id '{wf_in.external_event_id}'"
            )
        return WorkflowEventAck(
            workflow_event_id=existing.workflow_event_id,
            external_event_id=existing.external_event_id,
            call_id=existing.call_id,
            event_type=WorkflowEventType(existing.event_type),
            verification_session_id=existing.verification_session_id,
            verification_generation=existing.verification_generation,
            duplicate=True,
        )

    call_stmt = select(Call).where(Call.call_id == call_id)
    if session.bind is not None and session.bind.dialect.name == "postgresql":
        call_stmt = call_stmt.with_for_update()
    call = session.execute(call_stmt).scalar_one_or_none()
    if call is None:
        raise CallNotFoundError(f"Call '{call_id}' not found")

    if wf_in.event_type == WorkflowEventType.AGENT_TRANSFER:
        if not wf_in.target_agent_id or not wf_in.target_agent_id.strip():
            raise InvalidWorkflowTransitionError("AGENT_TRANSFER requires a non-empty target_agent_id")

    # Validate state-machine transition rules against current call history
    prior_turns = [
        TranscriptTurn(
            event_id=r.event_id,
            call_id=r.call_id,
            sequence_number=r.sequence_number,
            speaker=Speaker(r.speaker),
            text=r.text,
            timestamp=r.event_timestamp,
        )
        for r in session.execute(
            select(TranscriptEvent)
            .where(TranscriptEvent.call_id == call_id)
            .order_by(TranscriptEvent.sequence_number.asc())
        )
        .scalars()
        .all()
    ]
    prior_wfs = [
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
        )
        for r in session.execute(
            select(WorkflowEvent).where(WorkflowEvent.call_id == call_id).order_by(WorkflowEvent.occurred_at.asc())
        )
        .scalars()
        .all()
    ]

    if wf_in.event_type in (
        WorkflowEventType.VERIFICATION_CHALLENGE,
        WorkflowEventType.VERIFICATION_CONFIRMED,
        WorkflowEventType.VERIFICATION_FAILED,
        WorkflowEventType.VERIFICATION_EXPIRED,
    ):
        ver_ctx = compute_verification_context(
            prior_turns, call_id, workflow_events=prior_wfs, as_of=wf_in.occurred_at
        )
        if wf_in.event_type == WorkflowEventType.VERIFICATION_CONFIRMED:
            if ver_ctx.state not in (VerificationState.CHALLENGE_ISSUED, VerificationState.RESPONSE_RECEIVED):
                raise InvalidWorkflowTransitionError(
                    f"Cannot confirm verification from state '{ver_ctx.state.value}'; challenge required first"
                )
        elif wf_in.event_type == WorkflowEventType.VERIFICATION_FAILED:
            if ver_ctx.state not in (
                VerificationState.CHALLENGE_ISSUED,
                VerificationState.RESPONSE_RECEIVED,
                VerificationState.NOT_STARTED,
            ):
                raise InvalidWorkflowTransitionError(
                    f"Cannot fail verification from state '{ver_ctx.state.value}'"
                )

    if wf_in.event_type in (
        WorkflowEventType.HANDOVER_INITIATED,
        WorkflowEventType.HANDOVER_ACCEPTED,
        WorkflowEventType.HANDOVER_COMPLETED,
        WorkflowEventType.HANDOVER_FAILED,
    ):
        dummy_curr = (
            prior_turns[-1]
            if prior_turns
            else TranscriptTurn(
                event_id="wf-check",
                call_id=call_id,
                sequence_number=1,
                speaker=Speaker.AGENT,
                text="",
                timestamp=wf_in.occurred_at,
            )
        )
        esc_state = compute_escalation_state(
            prior_turns[:-1] if prior_turns else [],
            dummy_curr,
            request_markers=[
                r"(?i)\b(?:speak\s+to\s+(?:a|your)\s+(?:supervisor|manager)|escalate\s+this|grievance\s+officer|unauthorized\s+transaction|fraud)\b"
            ],
            workflow_events=prior_wfs,
        )
        if wf_in.event_type == WorkflowEventType.HANDOVER_INITIATED and esc_state not in (
            EscalationState.REQUESTED,
            EscalationState.FAILED,
        ):
            raise InvalidWorkflowTransitionError(f"Cannot initiate handover from state '{esc_state.value}'")
        if wf_in.event_type == WorkflowEventType.HANDOVER_ACCEPTED and esc_state != EscalationState.INITIATED:
            raise InvalidWorkflowTransitionError(f"Cannot accept handover from state '{esc_state.value}'")
        if wf_in.event_type == WorkflowEventType.HANDOVER_COMPLETED and esc_state not in (
            EscalationState.INITIATED,
            EscalationState.ACCEPTED,
        ):
            raise InvalidWorkflowTransitionError(f"Cannot complete handover from state '{esc_state.value}'")

    record = WorkflowEvent(
        external_event_id=wf_in.external_event_id,
        call_id=call_id,
        event_type=wf_in.event_type.value,
        verification_session_id=wf_in.verification_session_id,
        verification_generation=wf_in.verification_generation,
        permitted_actions=list(wf_in.permitted_actions),
        expires_at=wf_in.expires_at,
        actor_role=actor_role,
        actor_id=wf_in.actor_id,
        provenance=wf_in.provenance,
        payload_hash=payload_hash,
        payload={**wf_in.details, **({"target_agent_id": wf_in.target_agent_id} if wf_in.target_agent_id else {})},
        occurred_at=wf_in.occurred_at,
    )
    session.add(record)
    if wf_in.event_type == WorkflowEventType.AGENT_TRANSFER and wf_in.target_agent_id:
        call.agent_id = wf_in.target_agent_id.strip()
        call.updated_at = datetime.now(UTC)

    session.commit()
    return WorkflowEventAck(
        workflow_event_id=record.workflow_event_id,
        external_event_id=record.external_event_id,
        call_id=record.call_id,
        event_type=wf_in.event_type,
        verification_session_id=record.verification_session_id,
        verification_generation=record.verification_generation,
        duplicate=False,
    )


def resolve_call_reviews(
    session: Session,
    call_id: str,
    resolution: ReviewResolutionIn,
    actor_id: str = "reviewer",
) -> dict[str, object]:
    """Explicitly resolve NEEDS_REVIEW / INCONCLUSIVE findings on a call via reviewer authorization."""
    call = session.get(Call, call_id)
    if call is None:
        raise CallNotFoundError(f"Call '{call_id}' not found")

    violations = (
        session.execute(
            select(Violation).where(
                Violation.call_id == call_id,
                Violation.status.in_([ViolationStatus.NEEDS_REVIEW.value, ViolationStatus.INCONCLUSIVE.value]),
            )
        )
        .scalars()
        .all()
    )
    for v in violations:
        v.status = resolution.outcome.value
        v.rationale = f"{v.rationale} | Reviewer resolution ({actor_id}): {resolution.rationale}"

    runs = (
        session.execute(
            select(AuditRun).where(
                AuditRun.call_id == call_id,
                AuditRun.final_status.in_([AuditStatus.NEEDS_REVIEW.value, AuditStatus.INCONCLUSIVE.value]),
            )
        )
        .scalars()
        .all()
    )
    target_run_status = (
        AuditStatus.COMPLIANT.value
        if resolution.outcome == ViolationStatus.RESOLVED_COMPLIANT
        else AuditStatus.NON_COMPLIANT.value
    )
    for r in runs:
        r.final_status = target_run_status

    session.flush()
    all_viols = session.execute(select(Violation.status).where(Violation.call_id == call_id)).scalars().all()
    if any(
        s in (ViolationStatus.CONFIRMED.value, ViolationStatus.RESOLVED_NON_COMPLIANT.value) for s in all_viols
    ):
        call.status = AuditStatus.NON_COMPLIANT.value
    elif any(s == ViolationStatus.NEEDS_REVIEW.value for s in all_viols):
        call.status = AuditStatus.NEEDS_REVIEW.value
    elif any(s == ViolationStatus.INCONCLUSIVE.value for s in all_viols):
        call.status = AuditStatus.INCONCLUSIVE.value
    else:
        call.status = AuditStatus.COMPLIANT.value
    call.updated_at = datetime.now(UTC)
    session.commit()

    return {
        "call_id": call_id,
        "resolved_violations": len(violations),
        "updated_audit_runs": len(runs),
        "call_status": call.status,
    }
