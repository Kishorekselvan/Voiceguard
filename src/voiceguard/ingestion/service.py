"""Transactional transcript intake, agent ownership validation, trusted workflow events, and review resolution."""

import hashlib
import json
from dataclasses import dataclass
from datetime import UTC, datetime
from uuid import uuid4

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


def resolve_active_authorized_agent(session: Session, call: Call) -> str | None:
    """Resolve the single currently active authorized agent for a call.

    - Only authenticated `workflow` AGENT_TRANSFER records establish a transferred owner.
    - If untrusted (e.g. legacy `reviewer`) AGENT_TRANSFER records exist with no subsequent
      authenticated `workflow` transfer, `Call.agent_id` cannot be trusted and this fails
      closed (returns None) until an explicit `workflow` transfer establishes ownership.
    """
    latest_trusted_transfer = session.execute(
        select(WorkflowEvent)
        .where(
            WorkflowEvent.call_id == call.call_id,
            WorkflowEvent.event_type == WorkflowEventType.AGENT_TRANSFER.value,
            WorkflowEvent.actor_role == "workflow",
        )
        .order_by(WorkflowEvent.occurred_at.desc(), WorkflowEvent.workflow_event_id.desc())
        .limit(1)
    ).scalar_one_or_none()
    if latest_trusted_transfer is not None:
        target = (latest_trusted_transfer.payload or {}).get("target_agent_id")
        if isinstance(target, str) and target.strip():
            return target.strip()

    has_untrusted_transfer = session.execute(
        select(WorkflowEvent.workflow_event_id)
        .where(
            WorkflowEvent.call_id == call.call_id,
            WorkflowEvent.event_type == WorkflowEventType.AGENT_TRANSFER.value,
            WorkflowEvent.actor_role != "workflow",
        )
        .limit(1)
    ).scalar_one_or_none()
    if has_untrusted_transfer is not None:
        return None

    return call.agent_id


def _is_agent_authorized_for_call(session: Session, call: Call, incoming_agent_id: str) -> bool:
    active_agent = resolve_active_authorized_agent(session, call)
    return active_agent is not None and active_agent == incoming_agent_id


def aggregate_call_status(run_statuses: list[str], violation_statuses: list[str]) -> str:
    """Aggregate call-level audit status from all AuditRun.final_status and Violation.status values.

    Precedence:
      NON_COMPLIANT > NEEDS_REVIEW > INCONCLUSIVE > PENDING > COMPLIANT
    """
    if (
        AuditStatus.NON_COMPLIANT.value in run_statuses
        or ViolationStatus.CONFIRMED.value in violation_statuses
        or ViolationStatus.RESOLVED_NON_COMPLIANT.value in violation_statuses
    ):
        return AuditStatus.NON_COMPLIANT.value
    if (
        AuditStatus.NEEDS_REVIEW.value in run_statuses
        or ViolationStatus.NEEDS_REVIEW.value in violation_statuses
    ):
        return AuditStatus.NEEDS_REVIEW.value
    if (
        AuditStatus.INCONCLUSIVE.value in run_statuses
        or ViolationStatus.INCONCLUSIVE.value in violation_statuses
    ):
        return AuditStatus.INCONCLUSIVE.value
    if not run_statuses:
        return AuditStatus.COMPLIANT.value if violation_statuses else AuditStatus.PENDING.value
    if AuditStatus.PENDING.value in run_statuses:
        return AuditStatus.PENDING.value
    return AuditStatus.COMPLIANT.value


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

    # Repeat duplicate check AFTER acquiring the Call lock to close concurrent TOCTOU windows
    existing_locked = session.execute(
        select(WorkflowEvent).where(WorkflowEvent.external_event_id == wf_in.external_event_id)
    ).scalar_one_or_none()
    if existing_locked is not None:
        if existing_locked.payload_hash != payload_hash or existing_locked.call_id != call_id:
            raise DuplicateConflictError(
                f"Conflicting workflow event payload for external_event_id '{wf_in.external_event_id}'"
            )
        return WorkflowEventAck(
            workflow_event_id=existing_locked.workflow_event_id,
            external_event_id=existing_locked.external_event_id,
            call_id=existing_locked.call_id,
            event_type=WorkflowEventType(existing_locked.event_type),
            verification_session_id=existing_locked.verification_session_id,
            verification_generation=existing_locked.verification_generation,
            duplicate=True,
        )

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
            if not wf_in.verification_session_id or wf_in.verification_generation is None:
                raise InvalidWorkflowTransitionError(
                    "VERIFICATION_CONFIRMED requires verification_session_id and verification_generation"
                )
            if (
                wf_in.verification_generation != ver_ctx.generation
                or wf_in.verification_session_id != ver_ctx.session_id
            ):
                raise InvalidWorkflowTransitionError(
                    f"Verification session/generation mismatch: "
                    f"expected ({ver_ctx.session_id}, gen={ver_ctx.generation}), "
                    f"got ({wf_in.verification_session_id}, gen={wf_in.verification_generation})"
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
            if ver_ctx.generation > 0 and (
                wf_in.verification_session_id != ver_ctx.session_id
                or wf_in.verification_generation != ver_ctx.generation
            ):
                raise InvalidWorkflowTransitionError(
                    f"VERIFICATION_FAILED mismatch: expected ({ver_ctx.session_id}, gen={ver_ctx.generation})"
                )
        elif wf_in.event_type == WorkflowEventType.VERIFICATION_EXPIRED:
            if ver_ctx.state not in (
                VerificationState.CHALLENGE_ISSUED,
                VerificationState.RESPONSE_RECEIVED,
                VerificationState.VERIFICATION_CONFIRMED,
            ):
                raise InvalidWorkflowTransitionError(
                    f"Cannot expire verification from state '{ver_ctx.state.value}'"
                )
            if (
                wf_in.verification_session_id != ver_ctx.session_id
                or wf_in.verification_generation != ver_ctx.generation
            ):
                raise InvalidWorkflowTransitionError(
                    f"VERIFICATION_EXPIRED mismatch: expected ({ver_ctx.session_id}, gen={ver_ctx.generation})"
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
            prior_turns,
            dummy_curr,
            request_markers=[
                r"(?i)\b(?:speak\s+to\s+(?:a|your)\s+(?:supervisor|manager)|escalate\s+this|grievance\s+officer|unauthorized\s+transaction|fraud)\b"
            ],
            workflow_events=prior_wfs,
            as_of=wf_in.occurred_at,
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
        if wf_in.event_type == WorkflowEventType.HANDOVER_FAILED and esc_state not in (
            EscalationState.REQUESTED,
            EscalationState.INITIATED,
            EscalationState.ACCEPTED,
        ):
            raise InvalidWorkflowTransitionError(f"Cannot fail handover from state '{esc_state.value}'")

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
        payload={
            **wf_in.details,
            **(
                {"source_agent_id": call.agent_id, "target_agent_id": wf_in.target_agent_id.strip()}
                if wf_in.event_type == WorkflowEventType.AGENT_TRANSFER and wf_in.target_agent_id
                else ({"target_agent_id": wf_in.target_agent_id} if wf_in.target_agent_id else {})
            ),
        },
        occurred_at=wf_in.occurred_at,
    )
    session.add(record)
    if wf_in.event_type == WorkflowEventType.AGENT_TRANSFER and wf_in.target_agent_id:
        call.agent_id = wf_in.target_agent_id.strip()
    call.audit_generation += 1
    call.updated_at = datetime.now(UTC)

    try:
        session.commit()
    except IntegrityError as exc:
        session.rollback()
        race_existing = session.execute(
            select(WorkflowEvent).where(WorkflowEvent.external_event_id == wf_in.external_event_id)
        ).scalar_one_or_none()
        if race_existing is not None:
            if race_existing.payload_hash != payload_hash or race_existing.call_id != call_id:
                raise DuplicateConflictError(
                    f"Conflicting workflow event payload for external_event_id '{wf_in.external_event_id}'"
                ) from exc
            return WorkflowEventAck(
                workflow_event_id=race_existing.workflow_event_id,
                external_event_id=race_existing.external_event_id,
                call_id=race_existing.call_id,
                event_type=WorkflowEventType(race_existing.event_type),
                verification_session_id=race_existing.verification_session_id,
                verification_generation=race_existing.verification_generation,
                duplicate=True,
            )
        raise DuplicateConflictError(
            f"Integrity conflict while ingesting workflow event '{wf_in.external_event_id}': {exc.orig}"
        ) from exc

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
    """Explicitly resolve targeted NEEDS_REVIEW / INCONCLUSIVE findings with immutable audit actions."""
    call = session.get(Call, call_id)
    if call is None:
        raise CallNotFoundError(f"Call '{call_id}' not found")

    if resolution.violation_id is not None and resolution.violation_ids is not None:
        raise InvalidWorkflowTransitionError("Specify either violation_id or violation_ids, not both")

    if resolution.violation_id is not None:
        target_ids = [resolution.violation_id.strip()]
    elif resolution.violation_ids is not None:
        target_ids = [vid.strip() for vid in resolution.violation_ids]
    else:
        raise InvalidWorkflowTransitionError("Explicit violation_id or violation_ids selection is required")

    if not target_ids or any(not vid for vid in target_ids) or len(target_ids) != len(set(target_ids)):
        raise InvalidWorkflowTransitionError("Explicit non-empty, unique violation_id(s) required")

    violations = (
        session.execute(
            select(Violation).where(
                Violation.call_id == call_id,
                Violation.violation_id.in_(target_ids),
            )
        )
        .scalars()
        .all()
    )
    if len(violations) != len(target_ids):
        found_ids = {v.violation_id for v in violations}
        missing_ids = [vid for vid in target_ids if vid not in found_ids]
        raise InvalidWorkflowTransitionError(
            f"Requested violation_id(s) do not belong to call '{call_id}': {missing_ids}"
        )

    non_resolvable = [
        v.violation_id
        for v in violations
        if v.status not in (ViolationStatus.NEEDS_REVIEW.value, ViolationStatus.INCONCLUSIVE.value)
    ]
    if non_resolvable:
        raise InvalidWorkflowTransitionError(
            f"Requested violation_id(s) are not in a resolvable state "
            f"(NEEDS_REVIEW/INCONCLUSIVE): {non_resolvable}"
        )

    now = datetime.now(UTC)
    audit_actions: list[dict[str, object]] = []
    affected_run_ids: set[str] = set()
    for v in violations:
        prev_state = v.status
        v.status = resolution.outcome.value
        v.rationale = f"{v.rationale} | Reviewer resolution ({actor_id}): {resolution.rationale}"
        affected_run_ids.add(v.audit_run_id)
        action_record = {
            "actor_id": actor_id,
            "resolved_at": now.isoformat(),
            "finding_id": v.violation_id,
            "audit_run_id": v.audit_run_id,
            "previous_state": prev_state,
            "new_state": resolution.outcome.value,
            "rationale": resolution.rationale,
        }
        audit_actions.append(action_record)
        session.add(
            WorkflowEvent(
                external_event_id=f"review-resolution:{v.violation_id}:{uuid4().hex[:12]}",
                call_id=call_id,
                event_type="REVIEW_RESOLUTION",
                actor_role="reviewer",
                actor_id=actor_id,
                provenance="authenticated:reviewer",
                payload_hash=hashlib.sha256(
                    json.dumps(action_record, sort_keys=True).encode("utf-8")
                ).hexdigest(),
                payload=action_record,
                occurred_at=now,
            )
        )

    session.flush()

    updated_runs = 0
    if affected_run_ids:
        runs = session.execute(select(AuditRun).where(AuditRun.audit_run_id.in_(affected_run_ids))).scalars().all()
        for r in runs:
            run_viols = (
                session.execute(select(Violation.status).where(Violation.audit_run_id == r.audit_run_id))
                .scalars()
                .all()
            )
            if any(
                s in (ViolationStatus.CONFIRMED.value, ViolationStatus.RESOLVED_NON_COMPLIANT.value)
                for s in run_viols
            ):
                new_run_status = AuditStatus.NON_COMPLIANT.value
            elif any(s == ViolationStatus.NEEDS_REVIEW.value for s in run_viols):
                new_run_status = AuditStatus.NEEDS_REVIEW.value
            elif any(s == ViolationStatus.INCONCLUSIVE.value for s in run_viols):
                new_run_status = AuditStatus.INCONCLUSIVE.value
            else:
                new_run_status = AuditStatus.COMPLIANT.value
            if r.final_status != new_run_status:
                r.final_status = new_run_status
                updated_runs += 1
        session.flush()

    all_run_statuses = list(
        session.execute(select(AuditRun.final_status).where(AuditRun.call_id == call_id)).scalars().all()
    )
    all_viols = list(
        session.execute(select(Violation.status).where(Violation.call_id == call_id)).scalars().all()
    )
    call.status = aggregate_call_status(all_run_statuses, all_viols)
    call.updated_at = now
    session.commit()

    return {
        "call_id": call_id,
        "resolved_violations": len(violations),
        "updated_audit_runs": updated_runs,
        "call_status": call.status,
        "audit_actions": audit_actions,
    }
