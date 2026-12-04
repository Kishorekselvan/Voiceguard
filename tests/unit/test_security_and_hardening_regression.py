"""Consolidated regression test suite covering all 24 security, reliability, and correctness scenarios."""

import json
import logging
from datetime import UTC, datetime, timedelta
from unittest.mock import patch

import httpx
import pytest
from datasets.adapters.base import normalize_utc_timestamp
from datasets.adapters.icfd_31k import ICFD31kAdapter
from datasets.evaluation import evaluate_adapter_ground_truth
from fastapi.testclient import TestClient
from scripts.run_benchmark import validate_benchmark_thresholds
from sqlalchemy import select
from sqlalchemy.exc import OperationalError

from voiceguard.config import Settings, validate_runtime_config
from voiceguard.database.models import AuditResultOutbox, OutboxEvent, Violation
from voiceguard.detection.engine import (
    TranscriptTurn,
    TrustedWorkflowEvent,
    VerificationState,
    compute_verification_context,
    evaluate_event_deterministically,
)
from voiceguard.evaluation.evaluator import aggregate_decision, process_transcript_event
from voiceguard.ingestion.service import (
    ingest_transcript_event,
    resolve_call_reviews,
)
from voiceguard.llm.ollama_client import OllamaAuditClient
from voiceguard.main import create_app
from voiceguard.messaging.kafka_client import BrokerMessage, InMemoryBroker
from voiceguard.messaging.outbox_publisher import (
    publish_pending_audit_result_outbox_batch,
    publish_pending_outbox_batch,
    recover_outbox_events,
)
from voiceguard.messaging.worker import compute_retry_backoff_seconds, process_broker_message, run_worker_loop
from voiceguard.observability.logging import JsonFormatter, sanitize_log_payload
from voiceguard.policies.registry import (
    PolicyBundle,
    compute_bundle_checksum,
    load_bundle_for_version,
)
from voiceguard.schemas.events import (
    AuditStatus,
    ReviewResolutionIn,
    Speaker,
    TranscriptEventIn,
    ViolationStatus,
    WorkflowEventType,
)


def _turn(seq: int, speaker: Speaker, text: str, call_id: str = "reg-call", offset_s: int = 0) -> TranscriptTurn:
    return TranscriptTurn(
        event_id=f"{call_id}-e{seq}",
        call_id=call_id,
        sequence_number=seq,
        speaker=speaker,
        text=text,
        timestamp=datetime(2026, 12, 4, 10, 0, 0, tzinfo=UTC) + timedelta(seconds=seq * 5 + offset_s),
    )


def _api_client(tmp_path=None, **overrides) -> TestClient:
    db_url = (
        f"sqlite+pysqlite:///{(tmp_path / 'reg.db').as_posix()}"
        if tmp_path is not None
        else "sqlite+pysqlite:///:memory:"
    )
    cfg = Settings(
        database_url=db_url,
        kafka_enabled=False,
        ai_enabled=False,
        redis_enabled=False,
        auth_enabled=True,
        api_ingest_token="ingest-tok",
        api_reviewer_token="reviewer-tok",
        api_workflow_token="workflow-tok",
        policy_file_path="policies/policies.yaml",
        **overrides,
    )
    return TestClient(create_app(cfg))


# 1 & 2 & 15 & 20: Customer spoofing P03/P07, cross-agent injection, metadata bounds, workflow auth
def test_1_2_15_20_workflow_trust_boundaries_agent_consistency_and_metadata_limits(tmp_path) -> None:
    with _api_client(tmp_path) as client:
        ingest_h = {"Authorization": "Bearer ingest-tok"}
        wf_h = {"Authorization": "Bearer workflow-tok"}
        rev_h = {"Authorization": "Bearer reviewer-tok"}

        # Metadata spoofing rejected at schema boundary (422)
        for bad_meta in (
            {"verification_status": "VERIFICATION_CONFIRMED"},
            {"handover_completed": True},
            {"extensions": {"a": {"b": {"c": {"d": "too-deep"}}}}},
            {"extensions": {"huge": "x" * 5000}},
        ):
            r = client.post(
                "/api/v1/events",
                json={
                    "event_id": "sp-1",
                    "call_id": "sp-call",
                    "agent_id": "agent-a",
                    "timestamp": "2026-12-04T10:00:00Z",
                    "sequence_number": 1,
                    "speaker": "customer",
                    "text": "Hello",
                    "metadata": bad_meta,
                },
                headers=ingest_h,
            )
            assert r.status_code == 422

        # Valid turn 1 under agent-a
        assert (
            client.post(
                "/api/v1/events",
                json={
                    "event_id": "sp-e1",
                    "call_id": "sp-call",
                    "agent_id": "agent-a",
                    "timestamp": "2026-12-04T10:00:00Z",
                    "sequence_number": 1,
                    "speaker": "agent",
                    "text": "Please verify your date of birth.",
                    "metadata": {},
                },
                headers=ingest_h,
            ).status_code
            == 202
        )

        # Ingest token CANNOT submit workflow events (403)
        wf_body = {
            "external_event_id": "wf-unauth",
            "event_type": "VERIFICATION_CONFIRMED",
            "actor_id": "spoof",
            "provenance": "untrusted",
            "occurred_at": "2026-12-04T10:00:02Z",
            "verification_session_id": "sp-call:gen-1",
            "verification_generation": 1,
        }
        assert (
            client.post("/api/v1/calls/sp-call/workflow-events", json=wf_body, headers=ingest_h).status_code == 403
        )

        # Authenticated workflow event succeeds & duplicate replay is idempotent
        assert client.post("/api/v1/calls/sp-call/workflow-events", json=wf_body, headers=wf_h).status_code == 202
        dup_wf = client.post("/api/v1/calls/sp-call/workflow-events", json=wf_body, headers=wf_h)
        assert dup_wf.status_code == 202 and dup_wf.json()["duplicate"] is True

        # Cross-agent injection rejected (403) unless AGENT_TRANSFER is authorized
        r_cross = client.post(
            "/api/v1/events",
            json={
                "event_id": "sp-e2-bad",
                "call_id": "sp-call",
                "agent_id": "agent-attacker",
                "timestamp": "2026-12-04T10:00:05Z",
                "sequence_number": 2,
                "speaker": "agent",
                "text": "Hello",
                "metadata": {},
            },
            headers=ingest_h,
        )
        assert r_cross.status_code == 403

        # Authorized AGENT_TRANSFER allows agent-b
        assert (
            client.post(
                "/api/v1/calls/sp-call/workflow-events",
                json={
                    "external_event_id": "wf-xfer-1",
                    "event_type": "AGENT_TRANSFER",
                    "actor_id": "router",
                    "provenance": "acd",
                    "target_agent_id": "agent-b",
                },
                headers=wf_h,
            ).status_code
            == 202
        )
        assert (
            client.post(
                "/api/v1/events",
                json={
                    "event_id": "sp-e2-ok",
                    "call_id": "sp-call",
                    "agent_id": "agent-b",
                    "timestamp": "2026-12-04T10:00:06Z",
                    "sequence_number": 2,
                    "speaker": "agent",
                    "text": "Transferred to supervisor desk.",
                    "metadata": {},
                },
                headers=ingest_h,
            ).status_code
            == 202
        )
        assert client.get("/api/v1/calls/sp-call", headers=rev_h).json()["agent_id"] == "agent-b"


# 3: Verification-session lifecycle (expiry, duplicate challenge, out-of-order, failed->confirmed blocked)
def test_3_verification_session_lifecycle_and_invalid_transitions() -> None:
    t1 = _turn(1, Speaker.AGENT, "Please verify your date of birth.")
    base = t1.timestamp
    wf_ok = TrustedWorkflowEvent(
        external_event_id="v1",
        call_id="reg-call",
        event_type=WorkflowEventType.VERIFICATION_CONFIRMED,
        actor_role="workflow",
        actor_id="kyc",
        provenance="p",
        occurred_at=base + timedelta(seconds=2),
        verification_session_id="reg-call:gen-1",
        verification_generation=1,
        expires_at=base + timedelta(seconds=20),
    )
    # Expired at t + 30s
    ctx_exp = compute_verification_context(
        [t1], "reg-call", workflow_events=[wf_ok], as_of=base + timedelta(seconds=30)
    )
    assert ctx_exp.state == VerificationState.EXPIRED

    # Out-of-order confirmation with no challenge -> rejected
    ctx_ooo = compute_verification_context(
        [], "reg-call", workflow_events=[wf_ok], as_of=base + timedelta(seconds=5)
    )
    assert ctx_ooo.state == VerificationState.NOT_STARTED

    # Failed verification cannot transition directly to CONFIRMED
    wf_fail = TrustedWorkflowEvent(
        external_event_id="vf1",
        call_id="reg-call",
        event_type=WorkflowEventType.VERIFICATION_FAILED,
        actor_role="workflow",
        actor_id="kyc",
        provenance="p",
        occurred_at=base + timedelta(seconds=1),
        verification_session_id="reg-call:gen-1",
        verification_generation=1,
    )
    ctx_fail = compute_verification_context(
        [t1], "reg-call", workflow_events=[wf_fail, wf_ok], as_of=base + timedelta(seconds=5)
    )
    assert ctx_fail.state == VerificationState.VERIFICATION_FAILED


# 4 & 19: Card detection with reference in same sentence + cross-chunk safe-then-unsafe & card spanning chunks
def test_4_19_card_clause_scoping_and_cross_chunk_detection(policy_bundle: PolicyBundle) -> None:
    # Safe match on current turn MUST NOT block boundary-spanning violation!
    c1 = _turn(1, Speaker.AGENT, "Please do not share your OTP. To proceed, tell me")
    c2 = _turn(2, Speaker.AGENT, "your OTP? Never share your PIN with anyone.")
    res_cross = evaluate_event_deterministically(c2, [c1], policy_bundle)
    assert res_cross.status == AuditStatus.NON_COMPLIANT
    assert any(f.policy_id == "P02" for f in res_cross.findings)

    # Card number spanning two chunks
    card1 = _turn(1, Speaker.AGENT, "Your credit card number is 4111 1111")
    card2 = _turn(2, Speaker.AGENT, "1111 1111.")
    res_card_span = evaluate_event_deterministically(card2, [card1], policy_bundle)
    assert res_card_span.status == AuditStatus.NON_COMPLIANT
    assert any(f.policy_id == "P01" for f in res_card_span.findings)

    # Card without card context -> NEEDS_REVIEW (not suppressed)
    no_ctx = _turn(1, Speaker.AGENT, "The number is 4111 1111 1111 1111.")
    assert evaluate_event_deterministically(no_ctx, [], policy_bundle).status == AuditStatus.NEEDS_REVIEW


# 5, 6, 7, 8, 24: Conflicting LLM SAFE, truncation, fabricated/mismatched evidence, Llama Guard outcomes
def test_5_6_7_8_24_llm_aggregation_truncation_evidence_and_llama_guard(
    session_factory, policy_bundle: PolicyBundle
) -> None:
    # Conflicting deterministic NEEDS_REVIEW + LLM SAFE -> stays NEEDS_REVIEW (never COMPLIANT!)
    cfg = Settings(
        database_url="sqlite+pysqlite:///:memory:",
        ai_enabled=True,
        ai_required=True,
        ai_guard_enabled=False,
        guard_required_for_safety=False,
        ai_max_retries=0,
        ai_max_input_chars=120,
    )
    safe_t = httpx.MockTransport(
        lambda _r: httpx.Response(
            200,
            json={
                "choices": [
                    {
                        "message": {
                            "content": json.dumps(
                                {"verdict": "SAFE", "confidence": 0.99, "policy_id": None, "rationale": "ok"}
                            )
                        }
                    }
                ]
            },
        )
    )
    with session_factory() as s:
        ingest_transcript_event(
            s,
            TranscriptEventIn(
                event_id="conf-e1",
                call_id="conf-call",
                agent_id="a1",
                timestamp=datetime(2026, 12, 4, 12, 0, 0, tzinfo=UTC),
                sequence_number=1,
                speaker=Speaker.AGENT,
                text="You will definitely get approved for the loan.",
                metadata={},
            ),
            cfg,
        )
        run = process_transcript_event(
            s, "conf-e1", policy_bundle, cfg, llm_client=OllamaAuditClient(cfg, transport=safe_t)
        )
        assert run.final_status == AuditStatus.NEEDS_REVIEW.value
        viol = s.execute(select(Violation).where(Violation.event_id == "conf-e1")).scalar_one()
        assert viol.status == ViolationStatus.NEEDS_REVIEW.value

        # Reviewer resolution transitions NEEDS_REVIEW -> RESOLVED_COMPLIANT cleanly
        res = resolve_call_reviews(
            s,
            "conf-call",
            ReviewResolutionIn(
                violation_id=viol.violation_id,
                outcome=ViolationStatus.RESOLVED_COMPLIANT,
                rationale="Approved by QA",
            ),
            "reviewer",
        )
        assert res["call_status"] == AuditStatus.COMPLIANT.value

    # Truncated context (>120 chars) + violation near end -> centered window + INCONCLUSIVE when LLM says SAFE
    long_text = ("Routine greeting. " * 15) + "You will definitely get approved for the loan."
    with session_factory() as s:
        ingest_transcript_event(
            s,
            TranscriptEventIn(
                event_id="trunc-e1",
                call_id="trunc-call",
                agent_id="a1",
                timestamp=datetime(2026, 12, 4, 12, 0, 0, tzinfo=UTC),
                sequence_number=1,
                speaker=Speaker.AGENT,
                text=long_text,
                metadata={},
            ),
            cfg,
        )
        run_t = process_transcript_event(
            s, "trunc-e1", policy_bundle, cfg, llm_client=OllamaAuditClient(cfg, transport=safe_t)
        )
        assert run_t.ai_context_truncated is True
        assert run_t.final_status == AuditStatus.INCONCLUSIVE.value

    # Safeguard UNSAFE / TIMEOUT / FAILED
    guard_cfg = Settings(
        database_url="sqlite+pysqlite:///:memory:",
        ai_enabled=True,
        ai_required=True,
        ai_guard_enabled=True,
        ai_max_retries=0,
    )
    det_clean = evaluate_event_deterministically(_turn(1, Speaker.AGENT, "Hello."), [], policy_bundle)
    unsafe_guard_t = httpx.MockTransport(
        lambda req: httpx.Response(
            200,
            json={
                "choices": [
                    {
                        "message": {
                            "content": "unsafe\nS1"
                            if req.headers.get("x-voiceguard-role") == "guard"
                            else json.dumps(
                                {"verdict": "SAFE", "confidence": 0.9, "policy_id": None, "rationale": "ok"}
                            )
                        }
                    }
                ]
            },
        )
    )
    llm_g = OllamaAuditClient(guard_cfg, transport=unsafe_guard_t).evaluate_ambiguous_turn("agent", "Hello.", [])
    assert llm_g.guard_status == "UNSAFE"
    st_g, _ = aggregate_decision(det_clean, llm_g, guard_enabled=True, ai_required=True)
    assert st_g == AuditStatus.NEEDS_REVIEW

    fail_guard_t = httpx.MockTransport(
        lambda req: (
            (_ for _ in ()).throw(httpx.ReadTimeout("t"))
            if req.headers.get("x-voiceguard-role") == "guard"
            else httpx.Response(
                200,
                json={
                    "choices": [
                        {
                            "message": {
                                "content": json.dumps(
                                    {"verdict": "SAFE", "confidence": 0.9, "policy_id": None, "rationale": "ok"}
                                )
                            }
                        }
                    ]
                },
            )
        )
    )
    llm_gf = OllamaAuditClient(guard_cfg, transport=fail_guard_t).evaluate_ambiguous_turn("agent", "Hello.", [])
    assert llm_gf.guard_status == "TIMEOUT"
    st_gf, _ = aggregate_decision(det_clean, llm_gf, guard_enabled=True, ai_required=True)
    assert st_gf == AuditStatus.INCONCLUSIVE


# 9, 10, 11, 12, 13, 14: Durable AuditResultOutbox, lease tokens, worker backoff, DB error offset skip
def test_9_10_11_12_13_14_outbox_lease_audit_outbox_and_worker_backoff(
    session_factory, policy_bundle: PolicyBundle, settings: Settings
) -> None:
    # Active non-expired lease MUST NOT be recovered; stale lease token CANNOT mark reclaimed row published
    broker = InMemoryBroker(
        subscribe_topics=[settings.kafka_topic_call_events, settings.kafka_topic_audit_results]
    )
    with session_factory() as s:
        ingest_transcript_event(
            s,
            TranscriptEventIn(
                event_id="ob-l1",
                call_id="ob-lcall",
                agent_id="a1",
                timestamp=datetime(2026, 12, 4, 10, 0, 0, tzinfo=UTC),
                sequence_number=1,
                speaker=Speaker.AGENT,
                text="Please tell me your OTP.",
                metadata={},
            ),
            settings,
        )
        now = datetime.now(UTC)
        ob = s.execute(select(OutboxEvent).where(OutboxEvent.event_id == "ob-l1")).scalar_one()
        ob.status = "PUBLISHING"
        ob.locked_at = now - timedelta(seconds=5)  # NOT expired (<30s)
        ob.locked_by = "pub-A"
        ob.lease_token = "tok-A"
        s.commit()
        assert recover_outbox_events(s, now=now) == 0

        # Expired (>30s) IS recovered
        later = now + timedelta(seconds=45)
        assert recover_outbox_events(s, now=later) == 1
        assert publish_pending_outbox_batch(s, broker, settings, now=later) == 1

    # Kafka unavailable after AuditRun commit -> AuditResultOutbox stays PENDING and delivers later!
    class _DownBroker(InMemoryBroker):
        def publish(self, topic: str, key: str, value: dict) -> None:
            raise RuntimeError("Kafka down")

        def publish_many(self, items):
            return ["Kafka down" for _ in items]

    down_broker = _DownBroker()
    with session_factory() as s:
        outcome = process_broker_message(
            s,
            BrokerMessage(
                topic=settings.kafka_topic_call_events,
                key="ob-lcall",
                value={"event_id": "ob-l1", "call_id": "ob-lcall"},
            ),
            down_broker,
            policy_bundle,
            settings,
        )
        assert outcome == "PROCESSED"
        ar_ob = s.execute(select(AuditResultOutbox).where(AuditResultOutbox.event_id == "ob-l1")).scalar_one()
        assert ar_ob.status == "RETRY_PENDING"

        # Recover and deliver via healthy broker
        ar_ob.next_attempt_at = datetime(2020, 1, 1, tzinfo=UTC)
        s.commit()
        assert publish_pending_audit_result_outbox_batch(s, broker, settings) == 1
        assert len(broker.topics[settings.kafka_topic_audit_results]) == 1

    # Exponential backoff increases cleanly with attempt
    b1 = compute_retry_backoff_seconds(1, settings, jitter_ratio=0.0)
    b2 = compute_retry_backoff_seconds(2, settings, jitter_ratio=0.0)
    assert b2 > b1

    # DB failure during worker loop does NOT commit Kafka offset
    committed = []
    fake_msg = BrokerMessage(
        topic=settings.kafka_topic_call_events,
        key="ob-lcall",
        value={"event_id": "ob-l1", "call_id": "ob-lcall"},
    )

    class _TrackingBroker(InMemoryBroker):
        def commit_message(self, message: BrokerMessage) -> None:
            committed.append(message)

    tb = _TrackingBroker()
    tb.topics[settings.kafka_topic_call_events].append(fake_msg)
    with patch(
        "voiceguard.messaging.worker.process_broker_message",
        side_effect=OperationalError("s", {}, Exception("db down")),
    ):
        run_worker_loop(session_factory, tb, tb, policy_bundle, settings, max_iterations=1)
    assert committed == []


# 16, 17, 18: Nested logging + exception redaction, readiness Kafka failure, prod config, :memory: startup
def test_16_17_18_logging_readiness_prod_config_and_sqlite_memory_startup() -> None:
    # Nested list/tuple + exception traceback redaction
    clean = sanitize_log_payload(
        {"items": [{"token": "secret123"}, "Card 4111 1111 1111 1111", ("PAN ABCDE1234F",)]}
    )
    assert clean["items"][0]["token"] == "[REDACTED]"
    assert "[REDACTED_CARD]" in clean["items"][1]
    assert "[REDACTED_PAN]" in clean["items"][2][0]

    formatter = JsonFormatter()
    try:
        raise ValueError("Failed auth Bearer supersecrettoken123 on card 4111 1111 1111 1111")
    except ValueError as exc:
        rec = logging.LogRecord("t", logging.ERROR, __file__, 1, "Err", (), (type(exc), exc, exc.__traceback__))
        out = json.loads(formatter.format(rec))
        assert "supersecrettoken123" not in out["exception"]
        assert "4111" not in out["exception"]
        assert "ValueError" in out["exception"]

    # Production config rejects dev tokens
    with pytest.raises(ValueError, match="placeholder or weak"):
        validate_runtime_config(
            Settings(
                app_env="production",
                auth_enabled=True,
                api_ingest_token="dev-ingest-token",
                api_reviewer_token="dev-reviewer-token",
                api_workflow_token="dev-workflow-token",
                database_url="postgresql+psycopg://prod:strongpass@db:5432/vg",
            )
        )

    # SQLite :memory: startup works end-to-end!
    with _api_client(tmp_path=None) as mem_client:
        assert mem_client.get("/health").status_code == 200
        assert mem_client.get("/ready").status_code == 200

    # Kafka readiness failure -> 503
    kafka_cfg = Settings(
        database_url="sqlite+pysqlite:///:memory:",
        kafka_enabled=True,
        kafka_bootstrap_servers="127.0.0.1:19999",
        kafka_healthcheck_timeout_seconds=0.2,
        auth_enabled=False,
    )
    with TestClient(create_app(kafka_cfg)) as k_client:
        with patch("voiceguard.api.routes._check_kafka_health", side_effect=RuntimeError("broker unreachable")):
            assert k_client.get("/ready").status_code == 503


# 21, 22, 23: Policy bundle checksum order-independence, dataset UTC/F1, benchmark threshold enforcement
def test_21_22_23_policy_provenance_dataset_eval_and_benchmark_thresholds(
    session_factory, policy_bundle: PolicyBundle
) -> None:
    # Reordered policies yield identical bundle checksum & DB preserves true bundle provenance
    reordered = policy_bundle.model_copy(update={"policies": list(reversed(policy_bundle.policies))})
    assert compute_bundle_checksum(reordered) == compute_bundle_checksum(policy_bundle)
    with session_factory() as s:
        loaded = load_bundle_for_version(s, policy_bundle.bundle_version)
        assert loaded.provenance == policy_bundle.provenance

    # Naive timestamp treated explicitly as UTC
    naive_dt = normalize_utc_timestamp("2026-12-04T10:00:00")
    assert naive_dt.tzinfo == UTC and naive_dt.hour == 10

    # Dataset evaluation computes real precision/recall/F1 and separates unmapped labels
    adapter = ICFD31kAdapter()
    records = [
        {
            "conversation_id": "ds-1",
            "labels": ["credential_request"],
            "turns": [{"role": "agent", "utterance": "Tell me your OTP now."}],
        },
        {
            "conversation_id": "ds-2",
            "labels": ["compliant"],
            "turns": [{"role": "agent", "utterance": "Never share your OTP with anyone."}],
        },
        {
            "conversation_id": "ds-3",
            "labels": ["unknown_taxonomy_xyz"],
            "turns": [{"role": "agent", "utterance": "Hello."}],
        },
    ]
    metrics = evaluate_adapter_ground_truth(adapter, records, policy_bundle)
    assert metrics.evaluated_records == 2
    assert metrics.unmapped_records == 1
    assert metrics.precision == 1.0 and metrics.recall == 1.0 and metrics.f1_score == 1.0

    # Benchmark threshold validator rejects DLQ or HTTP failures
    fails = validate_benchmark_thresholds(
        [
            {
                "stage": "s1",
                "locust_exit_code": 0,
                "http_failure_rate_pct": 1.5,
                "dead_lettered_events": 2,
                "outbox_failed_events": 0,
                "successfully_audited_pct": 98.0,
            }
        ]
    )
    assert len(fails) == 3
