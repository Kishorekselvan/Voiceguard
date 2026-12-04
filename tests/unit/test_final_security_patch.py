"""Focused regression tests for Final Targeted Security and Reliability Patch (C-01, C-02, H-01, H-02)."""

from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import patch

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import create_engine, select
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from voiceguard.database.models import AuditRun, Base, OutboxEvent, TranscriptEvent, Violation, WorkflowEvent
from voiceguard.detection.engine import (
    EscalationState,
    TranscriptTurn,
    TrustedWorkflowEvent,
    VerificationState,
    compute_escalation_state,
    compute_verification_context,
)
from voiceguard.evaluation.evaluator import process_transcript_event
from voiceguard.ingestion.service import ingest_transcript_event
from voiceguard.main import create_app
from voiceguard.messaging.kafka_client import BrokerMessage, InMemoryBroker
from voiceguard.messaging.outbox_publisher import publish_pending_outbox_batch
from voiceguard.messaging.worker import (
    compute_retry_backoff_seconds,
    drain_broker_messages,
    process_broker_message,
    run_worker_loop,
)
from voiceguard.policies.registry import load_policy_bundle, sync_policies_to_db
from voiceguard.schemas.events import (
    AuditStatus,
    Speaker,
    TranscriptEventIn,
    ViolationStatus,
    WorkflowEventType,
)


def _settings(**overrides) -> object:
    from voiceguard.config import Settings

    defaults = dict(
        database_url="sqlite+pysqlite:///:memory:",
        kafka_enabled=False,
        auth_enabled=True,
        api_ingest_token="ingest-secret-token-9999",
        api_reviewer_token="reviewer-secret-token-9999",
        api_workflow_token="workflow-secret-token-9999",
        ai_enabled=False,
        ai_required=False,
    )
    defaults.update(overrides)
    return Settings(**defaults)


@pytest.fixture
def mem_db():
    engine = create_engine(
        "sqlite+pysqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
        future=True,
    )
    Base.metadata.create_all(engine)
    factory = sessionmaker(bind=engine, autoflush=False, expire_on_commit=False, future=True)
    bundle = load_policy_bundle(Path("policies/policies.yaml"))
    with factory() as s:
        sync_policies_to_db(s, bundle)
    try:
        yield factory, bundle
    finally:
        engine.dispose()


# ── FIX C-01: Reviewer credentials must not authorize transcript ingestion ────────────────────────────
def test_c01_strict_credential_separation() -> None:
    cfg = _settings()
    app = create_app(cfg)
    ingest_h = {"Authorization": f"Bearer {cfg.api_ingest_token}"}
    rev_h = {"Authorization": f"Bearer {cfg.api_reviewer_token}"}
    wf_h = {"Authorization": f"Bearer {cfg.api_workflow_token}"}

    ev1 = {
        "event_id": "c01-e1",
        "call_id": "c01-call",
        "agent_id": "agent-1",
        "timestamp": "2026-12-04T10:00:00Z",
        "sequence_number": 1,
        "speaker": "agent",
        "text": "Please verify your date of birth.",
        "metadata": {},
    }
    batch_body = {
        "events": [
            {
                **ev1,
                "event_id": "c01-e2",
                "sequence_number": 2,
                "timestamp": "2026-12-04T10:00:05Z",
                "text": "Hello again.",
            }
        ]
    }

    with TestClient(app) as client:
        # Reviewer & workflow tokens CANNOT submit single or batch transcript events (403)
        assert client.post("/api/v1/events", json=ev1, headers=rev_h).status_code == 403
        assert client.post("/api/v1/events/batch", json=batch_body, headers=rev_h).status_code == 403
        assert client.post("/api/v1/events", json=ev1, headers=wf_h).status_code == 403
        assert client.post("/api/v1/events/batch", json=batch_body, headers=wf_h).status_code == 403

        # Valid ingestion token CAN submit single and batch events (202)
        assert client.post("/api/v1/events", json=ev1, headers=ingest_h).status_code == 202
        assert client.post("/api/v1/events/batch", json=batch_body, headers=ingest_h).status_code == 202

        # Ingestion token CANNOT access reviewer-only operations (403)
        assert client.get("/api/v1/calls/c01-call", headers=ingest_h).status_code == 403
        assert client.get("/api/v1/metrics", headers=ingest_h).status_code == 403

        # Reviewer token CAN access authorized review operations (200)
        assert client.get("/api/v1/calls/c01-call", headers=rev_h).status_code == 200
        assert client.get("/api/v1/metrics", headers=rev_h).status_code == 200

        # Workflow token CAN access authorized workflow operations (202)
        assert (
            client.post(
                "/api/v1/calls/c01-call/workflow-events",
                json={
                    "external_event_id": "c01-wf-1",
                    "event_type": "VERIFICATION_CONFIRMED",
                    "actor_id": "kyc",
                    "provenance": "kyc",
                    "occurred_at": "2026-12-04T10:00:02Z",
                    "verification_session_id": "c01-call:gen-1",
                    "verification_generation": 1,
                },
                headers=wf_h,
            ).status_code
            == 202
        )


# ── FIX C-02: Historical reviewer-created workflow events must not be trusted ─────────────────────────
def test_c02_historical_reviewer_workflow_untrusted_and_preserved(mem_db) -> None:
    factory, _bundle = mem_db
    base = datetime(2026, 12, 4, 10, 0, 0, tzinfo=UTC)
    turn_chal = TranscriptTurn(
        event_id="c02-t1",
        call_id="c02-call",
        sequence_number=1,
        speaker=Speaker.AGENT,
        text="Please verify your date of birth.",
        timestamp=base,
    )
    turn_esc = TranscriptTurn(
        event_id="c02-t2",
        call_id="c02-call",
        sequence_number=2,
        speaker=Speaker.CUSTOMER,
        text="Please let me speak to a supervisor.",
        timestamp=base + timedelta(seconds=1),
    )

    # 1. Historical reviewer-created verification confirmation CANNOT establish verification
    legacy_rev_ver = TrustedWorkflowEvent(
        external_event_id="legacy-rev-ver",
        call_id="c02-call",
        event_type=WorkflowEventType.VERIFICATION_CONFIRMED,
        actor_role="reviewer",
        actor_id="old-rev",
        provenance="legacy",
        occurred_at=base + timedelta(seconds=2),
        verification_session_id="c02-call:gen-1",
        verification_generation=1,
    )
    ctx_ver = compute_verification_context([turn_chal], "c02-call", workflow_events=[legacy_rev_ver])
    assert ctx_ver.state == VerificationState.CHALLENGE_ISSUED
    assert any("UNTRUSTED_LEGACY_ROLE(reviewer)" in tr for tr in ctx_ver.transitions)

    # 2. Historical reviewer-created handover completion CANNOT resolve escalation
    legacy_rev_init = TrustedWorkflowEvent(
        external_event_id="legacy-rev-init",
        call_id="c02-call",
        event_type=WorkflowEventType.HANDOVER_INITIATED,
        actor_role="reviewer",
        actor_id="old-rev",
        provenance="legacy",
        occurred_at=base + timedelta(seconds=2),
    )
    legacy_rev_done = TrustedWorkflowEvent(
        external_event_id="legacy-rev-done",
        call_id="c02-call",
        event_type=WorkflowEventType.HANDOVER_COMPLETED,
        actor_role="reviewer",
        actor_id="old-rev",
        provenance="legacy",
        occurred_at=base + timedelta(seconds=3),
    )
    esc_legacy = compute_escalation_state(
        [turn_chal],
        turn_esc,
        request_markers=[r"(?i)speak\s+to\s+a\s+supervisor"],
        workflow_events=[legacy_rev_init, legacy_rev_done],
        as_of=base + timedelta(seconds=5),
    )
    assert esc_legacy == EscalationState.REQUESTED

    # 3. Valid workflow-created verification confirmation & handover completion remain functional
    valid_wf_ver = TrustedWorkflowEvent(
        external_event_id="wf-ver-ok",
        call_id="c02-call",
        event_type=WorkflowEventType.VERIFICATION_CONFIRMED,
        actor_role="workflow",
        actor_id="kyc",
        provenance="authenticated:workflow",
        occurred_at=base + timedelta(seconds=2),
        verification_session_id="c02-call:gen-1",
        verification_generation=1,
    )
    assert (
        compute_verification_context([turn_chal], "c02-call", workflow_events=[valid_wf_ver]).state
        == VerificationState.VERIFICATION_CONFIRMED
    )

    valid_wf_init = TrustedWorkflowEvent(
        external_event_id="wf-init-ok",
        call_id="c02-call",
        event_type=WorkflowEventType.HANDOVER_INITIATED,
        actor_role="workflow",
        actor_id="acd",
        provenance="authenticated:workflow",
        occurred_at=base + timedelta(seconds=2),
    )
    valid_wf_done = TrustedWorkflowEvent(
        external_event_id="wf-done-ok",
        call_id="c02-call",
        event_type=WorkflowEventType.HANDOVER_COMPLETED,
        actor_role="workflow",
        actor_id="acd",
        provenance="authenticated:workflow",
        occurred_at=base + timedelta(seconds=3),
    )
    assert (
        compute_escalation_state(
            [turn_chal],
            turn_esc,
            request_markers=[r"(?i)speak\s+to\s+a\s+supervisor"],
            workflow_events=[valid_wf_init, valid_wf_done],
            as_of=base + timedelta(seconds=5),
        )
        == EscalationState.COMPLETED
    )

    # 4. Historical reviewer-created AGENT_TRANSFER in DB is preserved but CANNOT authorize target agent
    cfg = _settings()
    app = create_app(cfg)
    ingest_h = {"Authorization": f"Bearer {cfg.api_ingest_token}"}
    with TestClient(app) as client:
        assert (
            client.post(
                "/api/v1/events",
                json={
                    "event_id": "c02-api-e1",
                    "call_id": "c02-api-call",
                    "agent_id": "agent-orig",
                    "timestamp": "2026-12-04T10:00:00Z",
                    "sequence_number": 1,
                    "speaker": "agent",
                    "text": "Hello",
                    "metadata": {},
                },
                headers=ingest_h,
            ).status_code
            == 202
        )
        with app.state.session_factory() as s:
            s.add(
                WorkflowEvent(
                    external_event_id="legacy-rev-xfer",
                    call_id="c02-api-call",
                    event_type=WorkflowEventType.AGENT_TRANSFER.value,
                    actor_role="reviewer",
                    actor_id="old-rev",
                    provenance="legacy",
                    payload_hash="legacy-hash",
                    payload={"target_agent_id": "agent-hijack"},
                    occurred_at=base + timedelta(seconds=2),
                )
            )
            s.commit()

        # Hijack agent CANNOT submit events via historical reviewer transfer
        assert (
            client.post(
                "/api/v1/events",
                json={
                    "event_id": "c02-api-e2",
                    "call_id": "c02-api-call",
                    "agent_id": "agent-hijack",
                    "timestamp": "2026-12-04T10:00:05Z",
                    "sequence_number": 2,
                    "speaker": "agent",
                    "text": "Spoof",
                    "metadata": {},
                },
                headers=ingest_h,
            ).status_code
            == 403
        )
        # Historical record remains preserved in DB
        with app.state.session_factory() as s:
            preserved = s.execute(
                select(WorkflowEvent).where(WorkflowEvent.external_event_id == "legacy-rev-xfer")
            ).scalar_one_or_none()
            assert preserved is not None


# ── FIX H-01: Prevent Kafka retry-topic busy loops with durable delayed retry scheduling ──────────────
def test_h01_durable_delayed_retry_no_busy_loop(mem_db) -> None:
    factory, bundle = mem_db
    cfg = _settings(kafka_max_retries=2, kafka_retry_backoff_ms=5000, kafka_retry_max_backoff_ms=10000)
    t0 = datetime(2026, 12, 4, 10, 0, 0, tzinfo=UTC)

    with factory() as s:
        ingest_transcript_event(
            s,
            TranscriptEventIn(
                event_id="h01-e1",
                call_id="h01-c1",
                agent_id="a1",
                timestamp=t0,
                sequence_number=1,
                speaker=Speaker.AGENT,
                text="Hello from failing event.",
            ),
            cfg,
        )
        ingest_transcript_event(
            s,
            TranscriptEventIn(
                event_id="h01-other",
                call_id="h01-c2",
                agent_id="a1",
                timestamp=t0,
                sequence_number=1,
                speaker=Speaker.AGENT,
                text="Hello from unrelated event.",
            ),
            cfg,
        )
        # Mark initial outbox rows published as if outbox already emitted them
        for ob in s.execute(select(OutboxEvent)).scalars().all():
            ob.status = "PUBLISHED"
        s.commit()

    # Exponential backoff remains bounded
    assert compute_retry_backoff_seconds(10, cfg, jitter_ratio=0.0) == 10.0

    broker = InMemoryBroker(subscribe_topics=[cfg.kafka_topic_call_events, cfg.kafka_topic_retry])
    broker.publish(
        cfg.kafka_topic_call_events,
        "h01-c1",
        {"event_id": "h01-e1", "call_id": "h01-c1", "force_error": "transient", "retry_attempt": 0},
    )
    broker.publish(
        cfg.kafka_topic_call_events,
        "h01-c2",
        {"event_id": "h01-other", "call_id": "h01-c2", "retry_attempt": 0},
    )

    # 1. Process initial batch at t0: h01-e1 fails -> scheduled durably in OutboxEvent; h01-other succeeds!
    stats = drain_broker_messages(
        factory, broker, broker, bundle, cfg, now_fn=lambda: t0, publish_due_retries=True
    )
    assert stats["RETRIED"] == 1
    assert stats["PROCESSED"] == 1
    # Future retry is NOT republished to Kafka!
    assert len(broker.topics[cfg.kafka_topic_retry]) == 0

    with factory() as s:
        ob = s.execute(select(OutboxEvent).where(OutboxEvent.event_id == "h01-e1")).scalar_one()
        assert ob.status == "RETRY_PENDING"
        assert ob.retry_count == 1
        due_time = (
            ob.next_attempt_at.replace(tzinfo=UTC)
            if ob.next_attempt_at.tzinfo is None
            else ob.next_attempt_at
        )
        assert due_time > t0

    # 2. Simulate early retry-topic message arrival before due_time -> persisted to OutboxEvent, NOT republished
    early_msg = BrokerMessage(
        topic=cfg.kafka_topic_retry,
        key="h01-c1",
        value={
            "event_id": "h01-e1",
            "call_id": "h01-c1",
            "retry_attempt": 1,
            "next_retry_at": due_time.isoformat(),
        },
    )
    with factory() as s:
        res_early = process_broker_message(s, early_msg, broker, bundle, cfg, now=t0 + timedelta(seconds=1))
        assert res_early == "DEFERRED"
    assert len(broker.topics[cfg.kafka_topic_retry]) == 0

    # 3. Worker restart + clock advancing past due_time -> outbox publishes due retry & worker processes it
    with factory() as s:
        published = publish_pending_outbox_batch(s, broker, cfg, now=due_time + timedelta(seconds=1))
        assert published == 1
    assert len(broker.topics[cfg.kafka_topic_retry]) == 1
    # Remove force_error on the queued retry to simulate transient issue resolved
    broker.topics[cfg.kafka_topic_retry][0].value.pop("force_error", None)
    stats2 = drain_broker_messages(
        factory,
        broker,
        broker,
        bundle,
        cfg,
        now_fn=lambda: due_time + timedelta(seconds=2),
        publish_due_retries=True,
    )
    assert stats2["PROCESSED"] == 1
    with factory() as s:
        te = s.execute(select(TranscriptEvent).where(TranscriptEvent.event_id == "h01-e1")).scalar_one()
        assert te.processing_status == "PROCESSED"


def test_h01_failed_retry_schedule_preserves_offset_and_dlq_on_exhaustion(mem_db) -> None:
    factory, bundle = mem_db
    cfg = _settings(kafka_max_retries=1, kafka_retry_backoff_ms=10, kafka_retry_max_backoff_ms=20)
    t0 = datetime(2026, 12, 4, 10, 0, 0, tzinfo=UTC)

    with factory() as s:
        ingest_transcript_event(
            s,
            TranscriptEventIn(
                event_id="h01-dlq",
                call_id="h01-c-dlq",
                agent_id="a1",
                timestamp=t0,
                sequence_number=1,
                speaker=Speaker.AGENT,
                text="Hello.",
            ),
            cfg,
        )

    broker = InMemoryBroker(subscribe_topics=[cfg.kafka_topic_call_events, cfg.kafka_topic_retry])
    broker.publish(
        cfg.kafka_topic_call_events,
        "h01-c-dlq",
        {"event_id": "h01-dlq", "call_id": "h01-c-dlq", "force_error": "boom", "retry_attempt": 0},
    )

    # DB error while scheduling retry MUST NOT commit Kafka offset
    with patch(
        "voiceguard.messaging.worker._schedule_durable_retry",
        side_effect=OperationalError("stmt", {}, Exception("db down")),
    ):
        run_worker_loop(factory, broker, broker, bundle, cfg, max_iterations=1)
    assert broker.committed_messages == []

    # Without DB failure, retry 1 schedules -> becomes due -> retry 2 exhausts kafka_max_retries=1 -> DLQ
    stats = drain_broker_messages(factory, broker, broker, bundle, cfg)
    assert stats["RETRIED"] == 1
    assert stats["DLQ"] == 1
    assert len(broker.topics[cfg.kafka_topic_dlq]) == 1


# ── FIX H-02: Require explicit finding selection for review resolution ────────────────────────────────
def test_h02_explicit_violation_selection_and_validation() -> None:
    cfg = _settings()
    app = create_app(cfg)
    ingest_h = {"Authorization": f"Bearer {cfg.api_ingest_token}"}
    rev_h = {"Authorization": f"Bearer {cfg.api_reviewer_token}"}
    wf_h = {"Authorization": f"Bearer {cfg.api_workflow_token}"}

    with TestClient(app) as client:
        for seq, eid in ((1, "h02-e1"), (2, "h02-e2"), (3, "h02-e3")):
            assert (
                client.post(
                    "/api/v1/events",
                    json={
                        "event_id": eid,
                        "call_id": "h02-call",
                        "agent_id": "a1",
                        "timestamp": f"2026-12-04T10:00:0{seq}Z",
                        "sequence_number": seq,
                        "speaker": "agent",
                        "text": f"You will definitely get approved for option {seq}.",
                        "metadata": {},
                    },
                    headers=ingest_h,
                ).status_code
                == 202
            )
        assert (
            client.post(
                "/api/v1/events",
                json={
                    "event_id": "h02-other-e1",
                    "call_id": "h02-other-call",
                    "agent_id": "a1",
                    "timestamp": "2026-12-04T10:00:01Z",
                    "sequence_number": 1,
                    "speaker": "agent",
                    "text": "You will definitely get approved.",
                    "metadata": {},
                },
                headers=ingest_h,
            ).status_code
            == 202
        )

        bundle = app.state.policy_bundle
        with app.state.session_factory() as s:
            for eid in ("h02-e1", "h02-e2", "h02-e3", "h02-other-e1"):
                process_transcript_event(s, eid, bundle, cfg)
            v1, v2, v3 = (
                s.execute(
                    select(Violation).where(Violation.call_id == "h02-call").order_by(Violation.created_at.asc())
                )
                .scalars()
                .all()
            )
            v_other = s.execute(select(Violation).where(Violation.call_id == "h02-other-call")).scalar_one()

        # Missing IDs, empty list, duplicate IDs, contradictory selection -> 422
        assert (
            client.post(
                "/api/v1/calls/h02-call/reviews/resolve",
                json={"outcome": "RESOLVED_COMPLIANT", "rationale": "Missing selection"},
                headers=rev_h,
            ).status_code
            == 422
        )
        assert (
            client.post(
                "/api/v1/calls/h02-call/reviews/resolve",
                json={"outcome": "RESOLVED_COMPLIANT", "rationale": "Empty list", "violation_ids": []},
                headers=rev_h,
            ).status_code
            == 422
        )
        assert (
            client.post(
                "/api/v1/calls/h02-call/reviews/resolve",
                json={
                    "outcome": "RESOLVED_COMPLIANT",
                    "rationale": "Duplicate IDs",
                    "violation_ids": [v1.violation_id, v1.violation_id],
                },
                headers=rev_h,
            ).status_code
            == 422
        )
        assert (
            client.post(
                "/api/v1/calls/h02-call/reviews/resolve",
                json={
                    "outcome": "RESOLVED_COMPLIANT",
                    "rationale": "Both fields",
                    "violation_id": v1.violation_id,
                    "violation_ids": [v2.violation_id],
                },
                headers=rev_h,
            ).status_code
            == 422
        )

        # Violation from another call -> 422
        assert (
            client.post(
                "/api/v1/calls/h02-call/reviews/resolve",
                json={
                    "outcome": "RESOLVED_COMPLIANT",
                    "rationale": "Wrong call",
                    "violation_id": v_other.violation_id,
                },
                headers=rev_h,
            ).status_code
            == 422
        )

        # Unauthorized callers cannot resolve findings (403)
        assert (
            client.post(
                "/api/v1/calls/h02-call/reviews/resolve",
                json={
                    "outcome": "RESOLVED_COMPLIANT",
                    "rationale": "Unauth",
                    "violation_id": v1.violation_id,
                },
                headers=ingest_h,
            ).status_code
            == 403
        )
        assert (
            client.post(
                "/api/v1/calls/h02-call/reviews/resolve",
                json={
                    "outcome": "RESOLVED_COMPLIANT",
                    "rationale": "Unauth",
                    "violation_id": v1.violation_id,
                },
                headers=wf_h,
            ).status_code
            == 403
        )

        # Resolve single violation_id (v1) -> leaves v2 & v3 untouched
        r_one = client.post(
            "/api/v1/calls/h02-call/reviews/resolve",
            json={
                "outcome": "RESOLVED_COMPLIANT",
                "rationale": "Verified safe disclaimer",
                "violation_id": v1.violation_id,
            },
            headers=rev_h,
        )
        assert r_one.status_code == 200
        assert r_one.json()["resolved_violations"] == 1
        assert r_one.json()["call_status"] == AuditStatus.NEEDS_REVIEW.value

        # Already-resolved v1 cannot be resolved again (422)
        assert (
            client.post(
                "/api/v1/calls/h02-call/reviews/resolve",
                json={
                    "outcome": "RESOLVED_NON_COMPLIANT",
                    "rationale": "Re-resolve",
                    "violation_id": v1.violation_id,
                },
                headers=rev_h,
            ).status_code
            == 422
        )

        # Resolve multiple explicit violation_ids ([v2, v3]) -> succeeds & updates call to COMPLIANT
        r_multi = client.post(
            "/api/v1/calls/h02-call/reviews/resolve",
            json={
                "outcome": "RESOLVED_COMPLIANT",
                "rationale": "Both approved",
                "violation_ids": [v2.violation_id, v3.violation_id],
            },
            headers=rev_h,
        )
        assert r_multi.status_code == 200
        assert r_multi.json()["resolved_violations"] == 2
        assert r_multi.json()["call_status"] == AuditStatus.COMPLIANT.value

        # Unrelated call's AuditRun & Violation remain NEEDS_REVIEW, and immutable REVIEW_RESOLUTION rows exist
        with app.state.session_factory() as s:
            other_run = s.execute(select(AuditRun).where(AuditRun.call_id == "h02-other-call")).scalar_one()
            assert other_run.final_status == AuditStatus.NEEDS_REVIEW.value
            res_rows = (
                s.execute(
                    select(WorkflowEvent).where(
                        WorkflowEvent.call_id == "h02-call",
                        WorkflowEvent.event_type == "REVIEW_RESOLUTION",
                    )
                )
                .scalars()
                .all()
            )
            assert len(res_rows) == 3
            assert all(r.payload["previous_state"] == ViolationStatus.NEEDS_REVIEW.value for r in res_rows)
