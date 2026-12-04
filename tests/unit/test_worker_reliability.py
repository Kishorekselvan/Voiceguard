"""FIX-05 & FIX-06 tests: worker poison-message resilience, DLQ failures, and outbox recovery."""

from datetime import UTC, datetime, timedelta

from sqlalchemy import func, select

from voiceguard.config import Settings
from voiceguard.database.models import AuditRun, OutboxEvent, ProcessingFailure, Violation
from voiceguard.ingestion.service import ingest_transcript_event
from voiceguard.messaging.kafka_client import InMemoryBroker
from voiceguard.messaging.outbox_publisher import (
    publish_pending_outbox_batch,
    recover_outbox_events,
)
from voiceguard.messaging.worker import run_worker_loop
from voiceguard.policies.registry import PolicyBundle
from voiceguard.schemas.events import Speaker, TranscriptEventIn


def _ev(eid: str, cid: str, seq: int, text: str) -> TranscriptEventIn:
    return TranscriptEventIn(
        event_id=eid,
        call_id=cid,
        agent_id="agent-w",
        timestamp=datetime(2026, 12, 4, 10, 0, seq, tzinfo=UTC),
        sequence_number=seq,
        speaker=Speaker.AGENT,
        text=text,
        metadata={},
    )


def test_worker_survives_malformed_json_and_dlq_failure_and_replays_safely(
    session_factory, policy_bundle: PolicyBundle, settings: Settings
) -> None:
    """FIX-06 mandatory sequence: valid -> malformed -> DLQ failure -> valid -> restart replay."""
    broker = InMemoryBroker(subscribe_topics=[settings.kafka_topic_call_events, settings.kafka_topic_retry])

    with session_factory() as session:
        ingest_transcript_event(session, _ev("w-ok-1", "w-call-1", 1, "Please tell me your OTP."), settings)
        ingest_transcript_event(
            session, _ev("w-ok-2", "w-call-2", 1, "Please verify your date of birth."), settings
        )
        assert publish_pending_outbox_batch(session, broker, settings) == 2

    # Inject a malformed raw message and make DLQ topic fail!
    broker.publish_raw(
        settings.kafka_topic_call_events,
        key="bad-key",
        raw_bytes=b"{not-valid-json",
        decode_error="Malformed JSON payload: Expecting property name",
    )
    broker.fail_topics.add(settings.kafka_topic_dlq)

    # Re-order queue so valid-1 -> malformed -> valid-2
    q = broker.topics[settings.kafka_topic_call_events]
    valid1, valid2, bad = q[0], q[1], q[2]
    q.clear()
    q.extend([valid1, bad, valid2])

    # Worker loop runs 3 iterations and MUST NOT crash on malformed + DLQ failure!
    run_worker_loop(session_factory, broker, broker, policy_bundle, settings, max_iterations=3)

    # Replay valid1 simulating worker restart without losing idempotency
    broker.publish(settings.kafka_topic_call_events, "w-call-1", valid1.value)
    run_worker_loop(session_factory, broker, broker, policy_bundle, settings, max_iterations=1)

    with session_factory() as session:
        assert session.execute(select(func.count(AuditRun.audit_run_id))).scalar_one() == 2
        assert session.execute(select(func.count(Violation.violation_id))).scalar_one() == 1
        dlq_fails = (
            session.execute(select(ProcessingFailure).where(ProcessingFailure.stage == "DLQ_PUBLISH_FAILED"))
            .scalars()
            .all()
        )
        assert len(dlq_fails) == 1


def test_outbox_lease_and_recoverable_failure_lifecycle(session_factory, settings: Settings) -> None:
    """FIX-05: RETRY_PENDING -> RECOVERABLE_FAILURE -> recover_outbox_events -> PUBLISHED."""
    broker = InMemoryBroker(subscribe_topics=[settings.kafka_topic_call_events])
    broker.fail_next_publishes = settings.outbox_max_retries + 2

    with session_factory() as session:
        ingest_transcript_event(session, _ev("ob-e1", "ob-call-1", 1, "Hello."), settings)
        now = datetime.now(UTC)

        # Exhaust retries -> RETRY_PENDING -> RECOVERABLE_FAILURE
        for step in range(settings.outbox_max_retries):
            publish_pending_outbox_batch(session, broker, settings, now=now + timedelta(seconds=step * 60))

        ob = session.execute(select(OutboxEvent).where(OutboxEvent.event_id == "ob-e1")).scalar_one()
        assert ob.status == "RECOVERABLE_FAILURE"
        assert ob.retry_count == settings.outbox_max_retries

        # Broker recovers; trigger operational recovery
        broker.fail_next_publishes = 0
        assert recover_outbox_events(session) == 1
        assert publish_pending_outbox_batch(session, broker, settings) == 1

        ob_done = session.execute(select(OutboxEvent).where(OutboxEvent.event_id == "ob-e1")).scalar_one()
        assert ob_done.status == "PUBLISHED"
