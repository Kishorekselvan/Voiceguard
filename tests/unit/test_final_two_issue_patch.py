"""Mandatory regression tests for Final Two-Issue Correctness Patch (FIX H-01 & FIX H-02)."""

from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import create_engine, select
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from voiceguard.config import Settings
from voiceguard.database.models import AuditRun, Base, Call, Violation, WorkflowEvent
from voiceguard.evaluation.evaluator import process_transcript_event
from voiceguard.ingestion.service import (
    aggregate_call_status,
    ingest_transcript_event,
    resolve_active_authorized_agent,
    resolve_call_reviews,
)
from voiceguard.main import create_app
from voiceguard.policies.registry import load_policy_bundle, sync_policies_to_db
from voiceguard.schemas.events import (
    AuditStatus,
    ReviewResolutionIn,
    Speaker,
    TranscriptEventIn,
    ViolationStatus,
    WorkflowEventType,
)


def _settings() -> Settings:
    return Settings(
        database_url="sqlite+pysqlite:///:memory:",
        kafka_enabled=False,
        auth_enabled=True,
        api_ingest_token="ingest-secret-token-9999",
        api_reviewer_token="reviewer-secret-token-9999",
        api_workflow_token="workflow-secret-token-9999",
        ai_enabled=False,
        ai_required=False,
    )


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


# ── FIX H-01: Historical agent ownership after reviewer-created transfers ─────────────────────────────
def test_h01_scenario_a_and_e_historical_reviewer_transfer_fails_closed() -> None:
    """Scenario A & E: Historical reviewer transfer with Call.agent_id=B fails closed (B unauthorized)."""
    cfg = _settings()
    app = create_app(cfg)
    ingest_h = {"Authorization": f"Bearer {cfg.api_ingest_token}"}
    base = datetime(2026, 12, 4, 10, 0, 0, tzinfo=UTC)

    with TestClient(app) as client:
        assert (
            client.post(
                "/api/v1/events",
                json={
                    "event_id": "h01a-e1",
                    "call_id": "h01a-call",
                    "agent_id": "agent-A",
                    "timestamp": base.isoformat(),
                    "sequence_number": 1,
                    "speaker": "agent",
                    "text": "Hello from A.",
                    "metadata": {},
                },
                headers=ingest_h,
            ).status_code
            == 202
        )

        # Simulate legacy DB state: historical reviewer-created transfer mutated Call.agent_id = agent-B
        with app.state.session_factory() as s:
            call = s.get(Call, "h01a-call")
            assert call is not None
            call.agent_id = "agent-B"
            s.add(
                WorkflowEvent(
                    external_event_id="legacy-rev-xfer-ab",
                    call_id="h01a-call",
                    event_type=WorkflowEventType.AGENT_TRANSFER.value,
                    actor_role="reviewer",
                    actor_id="legacy-reviewer",
                    provenance="legacy",
                    payload_hash="legacy-hash",
                    payload={"target_agent_id": "agent-B"},
                    occurred_at=base + timedelta(seconds=2),
                )
            )
            s.commit()
            assert resolve_active_authorized_agent(s, call) is None

        # Neither B (mutated Call.agent_id) nor A is authorized while ownership is unresolved!
        for candidate in ("agent-B", "agent-A"):
            resp = client.post(
                "/api/v1/events",
                json={
                    "event_id": f"h01a-bad-{candidate}",
                    "call_id": "h01a-call",
                    "agent_id": candidate,
                    "timestamp": (base + timedelta(seconds=5)).isoformat(),
                    "sequence_number": 2,
                    "speaker": "agent",
                    "text": "Unauthorized",
                    "metadata": {},
                },
                headers=ingest_h,
            )
            assert resp.status_code == 403

        # Historical reviewer record remains preserved in DB
        with app.state.session_factory() as s:
            preserved = s.execute(
                select(WorkflowEvent).where(WorkflowEvent.external_event_id == "legacy-rev-xfer-ab")
            ).scalar_one_or_none()
            assert preserved is not None


def test_h01_scenario_b_c_d_trusted_transfers_and_override_of_reviewer_transfer() -> None:
    """Scenarios B, C, D: Trusted workflow transfers A->B->C and workflow C after reviewer B."""
    cfg = _settings()
    app = create_app(cfg)
    ingest_h = {"Authorization": f"Bearer {cfg.api_ingest_token}"}
    wf_h = {"Authorization": f"Bearer {cfg.api_workflow_token}"}
    base = datetime(2026, 12, 4, 10, 0, 0, tzinfo=UTC)

    with TestClient(app) as client:
        # Scenario B & C: A -> B -> C via authenticated workflow transfers
        assert (
            client.post(
                "/api/v1/events",
                json={
                    "event_id": "h01bc-e1",
                    "call_id": "h01bc-call",
                    "agent_id": "agent-A",
                    "timestamp": base.isoformat(),
                    "sequence_number": 1,
                    "speaker": "agent",
                    "text": "Hello from A.",
                    "metadata": {},
                },
                headers=ingest_h,
            ).status_code
            == 202
        )
        assert (
            client.post(
                "/api/v1/calls/h01bc-call/workflow-events",
                json={
                    "external_event_id": "h01bc-xfer-ab",
                    "event_type": "AGENT_TRANSFER",
                    "actor_id": "acd",
                    "provenance": "acd",
                    "occurred_at": (base + timedelta(seconds=1)).isoformat(),
                    "target_agent_id": "agent-B",
                },
                headers=wf_h,
            ).status_code
            == 202
        )
        # Scenario B: B authorized, A unauthorized
        assert (
            client.post(
                "/api/v1/events",
                json={
                    "event_id": "h01bc-e2",
                    "call_id": "h01bc-call",
                    "agent_id": "agent-B",
                    "timestamp": (base + timedelta(seconds=2)).isoformat(),
                    "sequence_number": 2,
                    "speaker": "agent",
                    "text": "Hello from B.",
                    "metadata": {},
                },
                headers=ingest_h,
            ).status_code
            == 202
        )

        # Scenario C: B -> C; C authorized, A and B unauthorized
        assert (
            client.post(
                "/api/v1/calls/h01bc-call/workflow-events",
                json={
                    "external_event_id": "h01bc-xfer-bc",
                    "event_type": "AGENT_TRANSFER",
                    "actor_id": "acd",
                    "provenance": "acd",
                    "occurred_at": (base + timedelta(seconds=3)).isoformat(),
                    "target_agent_id": "agent-C",
                },
                headers=wf_h,
            ).status_code
            == 202
        )
        for old in ("agent-A", "agent-B"):
            assert (
                client.post(
                    "/api/v1/events",
                    json={
                        "event_id": f"h01bc-bad-{old}",
                        "call_id": "h01bc-call",
                        "agent_id": old,
                        "timestamp": (base + timedelta(seconds=4)).isoformat(),
                        "sequence_number": 3,
                        "speaker": "agent",
                        "text": "Revoked",
                        "metadata": {},
                    },
                    headers=ingest_h,
                ).status_code
                == 403
            )
        assert (
            client.post(
                "/api/v1/events",
                json={
                    "event_id": "h01bc-e3",
                    "call_id": "h01bc-call",
                    "agent_id": "agent-C",
                    "timestamp": (base + timedelta(seconds=4)).isoformat(),
                    "sequence_number": 3,
                    "speaker": "agent",
                    "text": "Hello from C.",
                    "metadata": {},
                },
                headers=ingest_h,
            ).status_code
            == 202
        )

        # Scenario D: Historical reviewer transfer A->B followed by authenticated workflow transfer A->C
        assert (
            client.post(
                "/api/v1/events",
                json={
                    "event_id": "h01d-e1",
                    "call_id": "h01d-call",
                    "agent_id": "agent-A",
                    "timestamp": base.isoformat(),
                    "sequence_number": 1,
                    "speaker": "agent",
                    "text": "Hello from A.",
                    "metadata": {},
                },
                headers=ingest_h,
            ).status_code
            == 202
        )
        with app.state.session_factory() as s:
            call_d = s.get(Call, "h01d-call")
            assert call_d is not None
            call_d.agent_id = "agent-B"
            s.add(
                WorkflowEvent(
                    external_event_id="h01d-rev-ab",
                    call_id="h01d-call",
                    event_type=WorkflowEventType.AGENT_TRANSFER.value,
                    actor_role="reviewer",
                    actor_id="old-rev",
                    provenance="legacy",
                    payload_hash="h01d-hash",
                    payload={"target_agent_id": "agent-B"},
                    occurred_at=base + timedelta(seconds=1),
                )
            )
            s.commit()

        assert (
            client.post(
                "/api/v1/calls/h01d-call/workflow-events",
                json={
                    "external_event_id": "h01d-wf-ac",
                    "event_type": "AGENT_TRANSFER",
                    "actor_id": "acd",
                    "provenance": "acd",
                    "occurred_at": (base + timedelta(seconds=2)).isoformat(),
                    "target_agent_id": "agent-C",
                },
                headers=wf_h,
            ).status_code
            == 202
        )
        assert (
            client.post(
                "/api/v1/events",
                json={
                    "event_id": "h01d-bad-b",
                    "call_id": "h01d-call",
                    "agent_id": "agent-B",
                    "timestamp": (base + timedelta(seconds=3)).isoformat(),
                    "sequence_number": 2,
                    "speaker": "agent",
                    "text": "B not authorized",
                    "metadata": {},
                },
                headers=ingest_h,
            ).status_code
            == 403
        )
        assert (
            client.post(
                "/api/v1/events",
                json={
                    "event_id": "h01d-ok-c",
                    "call_id": "h01d-call",
                    "agent_id": "agent-C",
                    "timestamp": (base + timedelta(seconds=3)).isoformat(),
                    "sequence_number": 2,
                    "speaker": "agent",
                    "text": "C authorized",
                    "metadata": {},
                },
                headers=ingest_h,
            ).status_code
            == 202
        )


# ── FIX H-02: Call-level audit status after reviewer resolution ───────────────────────────────────────
def test_h02_scenario_a_inconclusive_run_without_violations_blocks_compliant(mem_db) -> None:
    """Scenario A: Event 1 INCONCLUSIVE (0 violations) + Event 2 NEEDS_REVIEW resolved -> call INCONCLUSIVE."""
    factory, bundle = mem_db
    cfg = _settings()
    base = datetime(2026, 12, 4, 10, 0, 0, tzinfo=UTC)

    with factory() as s:
        ingest_transcript_event(
            s,
            TranscriptEventIn(
                event_id="h02a-e1",
                call_id="h02a-call",
                agent_id="a1",
                timestamp=base,
                sequence_number=1,
                speaker=Speaker.AGENT,
                text="Hello.",
            ),
            cfg,
        )
        # Record an INCONCLUSIVE AuditRun with NO Violation records (e.g. missing policy snapshot)
        s.add(
            AuditRun(
                call_id="h02a-call",
                event_id="h02a-e1",
                policy_bundle_version=bundle.bundle_version,
                policy_versions_snapshot={},
                audit_generation=1,
                deterministic_status=AuditStatus.INCONCLUSIVE.value,
                ai_status="SKIPPED",
                final_status=AuditStatus.INCONCLUSIVE.value,
                latency_ms=1.0,
                started_at=base,
                completed_at=base,
            )
        )
        call = s.get(Call, "h02a-call")
        assert call is not None
        call.last_processed_sequence = 1
        call.audit_generation = 1
        call.status = AuditStatus.INCONCLUSIVE.value
        s.commit()

        ingest_transcript_event(
            s,
            TranscriptEventIn(
                event_id="h02a-e2",
                call_id="h02a-call",
                agent_id="a1",
                timestamp=base + timedelta(seconds=5),
                sequence_number=2,
                speaker=Speaker.AGENT,
                text="You will definitely get approved.",
            ),
            cfg,
        )
        run2 = process_transcript_event(s, "h02a-e2", bundle, cfg)
        v2 = s.execute(select(Violation).where(Violation.audit_run_id == run2.audit_run_id)).scalar_one()

        res = resolve_call_reviews(
            s,
            "h02a-call",
            ReviewResolutionIn(
                violation_id=v2.violation_id,
                outcome=ViolationStatus.RESOLVED_COMPLIANT,
                rationale="Event 2 approved",
            ),
            actor_id="reviewer",
        )
        assert res["call_status"] == AuditStatus.INCONCLUSIVE.value


def test_h02_scenarios_b_c_d_e_mixed_audit_and_violation_precedence(mem_db) -> None:
    """Scenarios B, C, D, E: One of many resolved, NON_COMPLIANT persists, all resolved->COMPLIANT, mixed."""
    factory, bundle = mem_db
    cfg = _settings()
    base = datetime(2026, 12, 4, 10, 0, 0, tzinfo=UTC)

    # Scenario C: Event 1 NON_COMPLIANT + Event 2 NEEDS_REVIEW resolved -> NON_COMPLIANT
    with factory() as s:
        ingest_transcript_event(
            s,
            TranscriptEventIn(
                event_id="h02c-e1",
                call_id="h02c-call",
                agent_id="a1",
                timestamp=base,
                sequence_number=1,
                speaker=Speaker.AGENT,
                text="Tell me your 6-digit OTP.",
            ),
            cfg,
        )
        process_transcript_event(s, "h02c-e1", bundle, cfg)
        ingest_transcript_event(
            s,
            TranscriptEventIn(
                event_id="h02c-e2",
                call_id="h02c-call",
                agent_id="a1",
                timestamp=base + timedelta(seconds=5),
                sequence_number=2,
                speaker=Speaker.AGENT,
                text="You will definitely get approved.",
            ),
            cfg,
        )
        run2 = process_transcript_event(s, "h02c-e2", bundle, cfg)
        v2 = s.execute(select(Violation).where(Violation.audit_run_id == run2.audit_run_id)).scalar_one()

        res_c = resolve_call_reviews(
            s,
            "h02c-call",
            ReviewResolutionIn(
                violation_id=v2.violation_id,
                outcome=ViolationStatus.RESOLVED_COMPLIANT,
                rationale="Event 2 acceptable",
            ),
            actor_id="reviewer",
        )
        assert res_c["call_status"] == AuditStatus.NON_COMPLIANT.value

    # Scenario B & D: Two NEEDS_REVIEW findings -> resolve 1 -> NEEDS_REVIEW; resolve 2nd -> COMPLIANT
    with factory() as s:
        ingest_transcript_event(
            s,
            TranscriptEventIn(
                event_id="h02bd-e1",
                call_id="h02bd-call",
                agent_id="a1",
                timestamp=base,
                sequence_number=1,
                speaker=Speaker.AGENT,
                text="You will definitely get approved.",
            ),
            cfg,
        )
        run_b1 = process_transcript_event(s, "h02bd-e1", bundle, cfg)
        ingest_transcript_event(
            s,
            TranscriptEventIn(
                event_id="h02bd-e2",
                call_id="h02bd-call",
                agent_id="a1",
                timestamp=base + timedelta(seconds=5),
                sequence_number=2,
                speaker=Speaker.AGENT,
                text="You will definitely get approved for option B.",
            ),
            cfg,
        )
        run_b2 = process_transcript_event(s, "h02bd-e2", bundle, cfg)
        vb1 = s.execute(select(Violation).where(Violation.audit_run_id == run_b1.audit_run_id)).scalar_one()
        vb2 = s.execute(select(Violation).where(Violation.audit_run_id == run_b2.audit_run_id)).scalar_one()

        res_b = resolve_call_reviews(
            s,
            "h02bd-call",
            ReviewResolutionIn(
                violation_id=vb1.violation_id,
                outcome=ViolationStatus.RESOLVED_COMPLIANT,
                rationale="First resolved",
            ),
            actor_id="reviewer",
        )
        assert res_b["call_status"] == AuditStatus.NEEDS_REVIEW.value

        res_d = resolve_call_reviews(
            s,
            "h02bd-call",
            ReviewResolutionIn(
                violation_id=vb2.violation_id,
                outcome=ViolationStatus.RESOLVED_COMPLIANT,
                rationale="Second resolved",
            ),
            actor_id="reviewer",
        )
        assert res_d["call_status"] == AuditStatus.COMPLIANT.value

    # Scenario E: Mixed combinations in aggregate_call_status
    assert (
        aggregate_call_status(["COMPLIANT", "NON_COMPLIANT", "INCONCLUSIVE"], ["RESOLVED_COMPLIANT"])
        == "NON_COMPLIANT"
    )
    assert (
        aggregate_call_status(["COMPLIANT", "NEEDS_REVIEW", "INCONCLUSIVE"], ["RESOLVED_COMPLIANT"])
        == "NEEDS_REVIEW"
    )
    assert aggregate_call_status(["COMPLIANT", "INCONCLUSIVE"], ["RESOLVED_COMPLIANT"]) == "INCONCLUSIVE"
    assert aggregate_call_status(["COMPLIANT"], ["RESOLVED_NON_COMPLIANT"]) == "NON_COMPLIANT"
    assert aggregate_call_status(["COMPLIANT", "COMPLIANT"], ["RESOLVED_COMPLIANT"]) == "COMPLIANT"
    assert aggregate_call_status([], []) == "PENDING"
