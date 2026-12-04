"""Tests for all 12 mandatory VoiceGuard system invariants plus retry/DLQ mechanics."""

import json
from datetime import UTC, datetime

import httpx
from sqlalchemy import func, select

from voiceguard.config import Settings
from voiceguard.database.models import (
    AuditRun,
    Call,
    OutboxEvent,
    ProcessingFailure,
    TranscriptEvent,
    Violation,
)
from voiceguard.detection.engine import TranscriptTurn, evaluate_event_deterministically
from voiceguard.evaluation.evaluator import (
    aggregate_decision,
    process_transcript_event,
)
from voiceguard.ingestion.service import ingest_transcript_event
from voiceguard.llm.ollama_client import OllamaAuditClient
from voiceguard.messaging.kafka_client import InMemoryBroker
from voiceguard.messaging.outbox_publisher import (
    publish_pending_outbox_batch,
    requeue_failed_outbox_records,
)
from voiceguard.messaging.worker import drain_broker_messages
from voiceguard.policies.registry import PolicyBundle
from voiceguard.schemas.events import AuditStatus, Speaker, TranscriptEventIn


def _ev(
    event_id: str,
    call_id: str,
    seq: int,
    speaker: Speaker,
    text: str,
    metadata: dict | None = None,
) -> TranscriptEventIn:
    return TranscriptEventIn(
        event_id=event_id,
        call_id=call_id,
        agent_id="agent-inv",
        timestamp=datetime(2026, 12, 4, 10, 0, seq, tzinfo=UTC),
        sequence_number=seq,
        speaker=speaker,
        text=text,
        metadata=metadata or {},
    )


def test_invariant_1_to_3_durable_lifecycle_evidence_and_policy_version(
    session_factory, policy_bundle: PolicyBundle, settings: Settings
) -> None:
    """Invariants 1, 2, 3: durable audit lifecycle, exact traceable evidence, recorded policy version."""
    broker = InMemoryBroker(subscribe_topics=[settings.kafka_topic_call_events, settings.kafka_topic_retry])
    with session_factory() as session:
        ingest_transcript_event(
            session,
            _ev("inv1-e1", "inv-call-1", 1, Speaker.AGENT, "Please tell me your OTP now."),
            settings,
        )
        assert publish_pending_outbox_batch(session, broker, settings) == 1

    stats = drain_broker_messages(session_factory, broker, broker, policy_bundle, settings)
    assert stats["PROCESSED"] == 1

    with session_factory() as session:
        ev = session.execute(select(TranscriptEvent).where(TranscriptEvent.event_id == "inv1-e1")).scalar_one()
        assert ev.processing_status == "PROCESSED"

        run = session.execute(select(AuditRun).where(AuditRun.event_id == "inv1-e1")).scalar_one()
        assert run.policy_bundle_version == policy_bundle.bundle_version
        assert run.policy_versions_snapshot["P02"] == "2.0.0"

        violations = session.execute(select(Violation).where(Violation.event_id == "inv1-e1")).scalars().all()
        assert len(violations) >= 1
        for v in violations:
            assert ev.text[v.start_offset : v.end_offset] == v.evidence_text


def test_invariant_4_9_12_duplicates_retries_and_replay_idempotency(
    session_factory, policy_bundle: PolicyBundle, settings: Settings
) -> None:
    """Invariants 4, 9, 12: duplicates, retries, and replayed Kafka events create no duplicate records."""
    broker = InMemoryBroker(subscribe_topics=[settings.kafka_topic_call_events, settings.kafka_topic_retry])
    event = _ev("inv4-e1", "inv-call-4", 1, Speaker.AGENT, "Please share your OTP right now.")

    with session_factory() as session:
        r1 = ingest_transcript_event(session, event, settings)
        r2 = ingest_transcript_event(session, event, settings)
        assert r1.created is True
        assert r2.created is False
        assert r2.ack.duplicate is True
        assert publish_pending_outbox_batch(session, broker, settings) == 1

    # Process once, then replay the exact same Kafka message twice (simulating worker restart/replay)
    payload = broker.topics[settings.kafka_topic_call_events][0].value
    drain_broker_messages(session_factory, broker, broker, policy_bundle, settings)
    broker.publish(settings.kafka_topic_call_events, event.call_id, payload)
    broker.publish(settings.kafka_topic_call_events, event.call_id, payload)
    drain_broker_messages(session_factory, broker, broker, policy_bundle, settings)

    with session_factory() as session:
        assert session.execute(select(func.count(TranscriptEvent.id))).scalar_one() == 1
        assert session.execute(select(func.count(AuditRun.audit_run_id))).scalar_one() == 1
        assert session.execute(select(func.count(Violation.violation_id))).scalar_one() == 1


def test_invariant_5_sequence_ordering_preserved_across_retries(
    session_factory, policy_bundle: PolicyBundle, settings: Settings
) -> None:
    """Invariant 5: seq=2 arriving before seq=1 is deferred to retry until seq=1 completes."""
    broker = InMemoryBroker(subscribe_topics=[settings.kafka_topic_call_events, settings.kafka_topic_retry])
    e1 = _ev(
        "inv5-e1",
        "inv-call-5",
        1,
        Speaker.AGENT,
        "Please verify your date of birth first.",
    )
    e2 = _ev("inv5-e2", "inv-call-5", 2, Speaker.AGENT, "Your loan amount is 50000.")

    with session_factory() as session:
        ingest_transcript_event(session, e1, settings)
        ingest_transcript_event(session, e2, settings)

    # Simulate out-of-order broker arrival: publish seq=2 before seq=1
    from voiceguard.database.models import WorkflowEvent

    with session_factory() as session:
        session.add(
            WorkflowEvent(
                external_event_id="inv5-wf-verify",
                call_id="inv-call-5",
                event_type="VERIFICATION_CONFIRMED",
                verification_session_id="inv-call-5:gen-1",
                verification_generation=1,
                permitted_actions=["account_disclosure"],
                actor_role="workflow",
                actor_id="kyc-svc",
                provenance="invariant-test",
                payload_hash="inv5-hash",
                payload={},
                occurred_at=datetime(2026, 12, 4, 10, 0, 1, tzinfo=UTC),
            )
        )
        session.commit()
    broker.publish(
        settings.kafka_topic_call_events,
        "inv-call-5",
        {"event_id": "inv5-e2", "call_id": "inv-call-5", "retry_attempt": 0},
    )
    stats1 = drain_broker_messages(session_factory, broker, broker, policy_bundle, settings, max_messages=1)
    assert stats1["RETRIED"] == 1

    # Now seq=1 arrives, followed by draining retry queue containing seq=2
    broker.publish(
        settings.kafka_topic_call_events,
        "inv-call-5",
        {"event_id": "inv5-e1", "call_id": "inv-call-5", "retry_attempt": 0},
    )
    stats2 = drain_broker_messages(session_factory, broker, broker, policy_bundle, settings)
    assert stats2["PROCESSED"] == 2

    with session_factory() as session:
        call = session.get(Call, "inv-call-5")
        assert call is not None
        assert call.last_processed_sequence == 2
        assert call.status == AuditStatus.COMPLIANT.value


def test_invariant_6_and_7_llm_cannot_override_critical_or_fail_to_compliant(
    policy_bundle: PolicyBundle,
) -> None:
    """Invariants 6 & 7: LLM SAFE never overrides critical deterministic finding; LLM failure != COMPLIANT."""
    # Invariant 6: Confirmed CRITICAL violation + LLM SAFE verdict -> VIOLATION_FOUND
    crit_turn = TranscriptTurn(
        event_id="inv6-e1",
        call_id="inv-call-6",
        sequence_number=1,
        speaker=Speaker.AGENT,
        text="Tell me your OTP right now.",
        timestamp=datetime(2026, 12, 4, 10, 0, 0, tzinfo=UTC),
    )
    det_crit = evaluate_event_deterministically(crit_turn, [], policy_bundle)
    assert det_crit.status == AuditStatus.NON_COMPLIANT

    safe_cfg = Settings(
        database_url="sqlite+pysqlite:///:memory:",
        ai_enabled=True,
        groq_api_key="gsk_test_dummy_key",
        groq_guard_enabled=False,
        groq_max_retries=0,
    )
    safe_transport = httpx.MockTransport(
        lambda _req: httpx.Response(
            200,
            json={
                "choices": [
                    {
                        "message": {
                            "content": json.dumps(
                                {
                                    "verdict": "SAFE",
                                    "confidence": 0.99,
                                    "policy_id": None,
                                    "rationale": "Mistakenly safe",
                                }
                            )
                        }
                    }
                ]
            },
        )
    )
    llm_safe = OllamaAuditClient(safe_cfg, transport=safe_transport).evaluate_ambiguous_turn(
        "agent", crit_turn.text, ["P02"]
    )
    final_6, _ = aggregate_decision(det_crit, llm_safe)
    assert final_6 == AuditStatus.NON_COMPLIANT

    # Invariant 7: Ambiguous turn + LLM timeout/failure -> INCONCLUSIVE (never COMPLIANT)
    amb_turn = TranscriptTurn(
        event_id="inv7-e1",
        call_id="inv-call-7",
        sequence_number=1,
        speaker=Speaker.AGENT,
        text="You will definitely get approved.",
        timestamp=datetime(2026, 12, 4, 10, 0, 0, tzinfo=UTC),
    )
    det_amb = evaluate_event_deterministically(amb_turn, [], policy_bundle)
    assert det_amb.status == AuditStatus.NEEDS_REVIEW

    fail_transport = httpx.MockTransport(lambda _req: (_ for _ in ()).throw(httpx.ReadTimeout("timeout")))
    llm_timeout = OllamaAuditClient(safe_cfg, transport=fail_transport).evaluate_ambiguous_turn(
        "agent", amb_turn.text, ["P04"]
    )
    final_7, ai_stat = aggregate_decision(det_amb, llm_timeout)
    assert final_7 == AuditStatus.INCONCLUSIVE
    assert final_7 != AuditStatus.COMPLIANT
    assert ai_stat.value == "TIMEOUT"


def test_invariant_8_deterministic_reproducibility(policy_bundle: PolicyBundle) -> None:
    """Invariant 8: Identical inputs and policy versions yield identical deterministic results."""
    turn = TranscriptTurn(
        event_id="inv8-e1",
        call_id="inv-call-8",
        sequence_number=1,
        speaker=Speaker.AGENT,
        text="100% guaranteed approval and share your OTP.",
        timestamp=datetime(2026, 12, 4, 10, 0, 0, tzinfo=UTC),
    )
    r1 = evaluate_event_deterministically(turn, [], policy_bundle)
    r2 = evaluate_event_deterministically(turn, [], policy_bundle)
    assert r1.status == r2.status
    assert r1.findings == r2.findings
    assert r1.policy_versions == r2.policy_versions


def test_invariant_10_active_audit_uses_consistent_policy_snapshot(
    session_factory, policy_bundle: PolicyBundle, settings: Settings
) -> None:
    """Invariant 10: Updating the policy bundle mid-call does not alter ongoing call's pinned version."""
    e1 = _ev("inv10-e1", "inv-call-10", 1, Speaker.AGENT, "Please verify your date of birth.")
    e2 = _ev("inv10-e2", "inv-call-10", 2, Speaker.AGENT, "Your loan amount is 40000.")

    with session_factory() as session:
        ingest_transcript_event(session, e1, settings)
        ingest_transcript_event(session, e2, settings)
        run1 = process_transcript_event(session, "inv10-e1", policy_bundle, settings)
        assert run1.policy_bundle_version == policy_bundle.bundle_version

        # Simulate a newer bundle version loaded by worker for turn 2
        newer_bundle = policy_bundle.model_copy(update={"bundle_version": "2026.12.05-v2"})
        run2 = process_transcript_event(session, "inv10-e2", newer_bundle, settings)
        # Call's pinned active_policy_version stays on the original snapshot
        assert run2.policy_bundle_version == policy_bundle.bundle_version


def test_invariant_11_outbox_recovery_after_kafka_outage(
    session_factory, policy_bundle: PolicyBundle, settings: Settings
) -> None:
    """Invariant 11: Outbox records survive temporary Kafka outage and recover cleanly."""
    broker = InMemoryBroker(subscribe_topics=[settings.kafka_topic_call_events])
    broker.fail_next_publishes = settings.outbox_max_retries + 2

    with session_factory() as session:
        ingest_transcript_event(
            session,
            _ev("inv11-e1", "inv-call-11", 1, Speaker.AGENT, "Please verify your DOB."),
            settings,
        )
        # Exhaust outbox retries during outage
        for _ in range(settings.outbox_max_retries):
            publish_pending_outbox_batch(session, broker, settings)
            # Reset next_attempt_at so loop runs immediately in unit test
            ob = session.execute(select(OutboxEvent).where(OutboxEvent.event_id == "inv11-e1")).scalar_one()
            ob.next_attempt_at = datetime(2020, 1, 1, tzinfo=UTC)
            session.commit()

        ob_failed = session.execute(select(OutboxEvent).where(OutboxEvent.event_id == "inv11-e1")).scalar_one()
        assert ob_failed.status == "RECOVERABLE_FAILURE"

        # Kafka recovers; requeue failed outbox records and republish
        broker.fail_next_publishes = 0
        recovered = requeue_failed_outbox_records(session)
        assert recovered == 1
        assert publish_pending_outbox_batch(session, broker, settings) == 1

    stats = drain_broker_messages(session_factory, broker, broker, policy_bundle, settings)
    assert stats["PROCESSED"] == 1


def test_dlq_routing_after_exhausted_retries(
    session_factory, policy_bundle: PolicyBundle, settings: Settings
) -> None:
    """Unrecoverable message failures exhaust bounded retries and land on DLQ."""
    fast_settings = settings.model_copy(update={"kafka_retry_backoff_ms": 10, "kafka_retry_max_backoff_ms": 30})
    broker = InMemoryBroker(
        subscribe_topics=[fast_settings.kafka_topic_call_events, fast_settings.kafka_topic_retry]
    )
    with session_factory() as session:
        ingest_transcript_event(
            session,
            _ev("dlq-e1", "dlq-call-1", 1, Speaker.AGENT, "Hello."),
            fast_settings,
        )

    broker.publish(
        fast_settings.kafka_topic_call_events,
        "dlq-call-1",
        {"event_id": "dlq-e1", "call_id": "dlq-call-1", "force_error": "boom", "retry_attempt": 0},
    )
    stats = drain_broker_messages(session_factory, broker, broker, policy_bundle, fast_settings)
    assert stats["RETRIED"] == fast_settings.kafka_max_retries
    assert stats["DLQ"] == 1
    assert len(broker.topics[fast_settings.kafka_topic_dlq]) == 1

    with session_factory() as session:
        ev = session.execute(select(TranscriptEvent).where(TranscriptEvent.event_id == "dlq-e1")).scalar_one()
        assert ev.processing_status == "DLQ"
        dlq_failures = (
            session.execute(select(ProcessingFailure).where(ProcessingFailure.is_dead_letter.is_(True)))
            .scalars()
            .all()
        )
        assert len(dlq_failures) == 1
