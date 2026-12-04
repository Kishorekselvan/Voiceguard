"""Regression and architecture tests for Mandatory Contextual AI & Hybrid Safety Architecture."""

import json
import threading
from datetime import UTC, datetime, timedelta
from pathlib import Path

import httpx
import pytest
from datasets.adapters.icfd_31k import ICFD31kAdapter
from datasets.evaluation import evaluate_adapter_hybrid
from fastapi.testclient import TestClient
from scripts.run_benchmark import PROFILES, validate_benchmark_thresholds
from sqlalchemy import create_engine, select
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from voiceguard.config import Settings
from voiceguard.database.models import AIReviewTask, AuditRun, Base, Call
from voiceguard.detection.engine import TranscriptTurn
from voiceguard.evaluation.evaluator import process_transcript_event
from voiceguard.ingestion.service import ingest_transcript_event, ingest_workflow_event
from voiceguard.llm.context_builder import build_conversation_context, mask_pii_with_mapping
from voiceguard.llm.ollama_client import (
    LLAMA_GUARD_CATEGORY_MAP,
    OllamaAuditClient,
    check_ollama_readiness,
)
from voiceguard.main import create_app
from voiceguard.messaging.ai_worker import process_ai_review_task, publish_pending_ai_review_tasks
from voiceguard.messaging.kafka_client import InMemoryBroker
from voiceguard.observability.redis_cache import RedisCacheClient
from voiceguard.policies.registry import (
    compute_bundle_checksum,
    load_bundle_with_cache,
    load_policy_bundle,
    sync_policies_to_db_with_cache,
)
from voiceguard.schemas.events import (
    AIStatus,
    AuditStatus,
    Speaker,
    TranscriptEventIn,
    WorkflowEventIn,
    WorkflowEventType,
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
        sync_policies_to_db_with_cache(s, bundle)
    try:
        yield factory, bundle
    finally:
        engine.dispose()


def _settings(**overrides) -> Settings:
    defaults = dict(
        database_url="sqlite+pysqlite:///:memory:",
        kafka_enabled=False,
        auth_enabled=True,
        api_ingest_token="ingest-secret-token-1234",
        api_reviewer_token="reviewer-secret-token-1234",
        api_workflow_token="workflow-secret-token-1234",
        ai_required=True,
        ai_enabled=True,
        groq_api_key="gsk_test_dummy_key",
        guard_required_for_safety=True,
        groq_guard_enabled=True,
        groq_max_retries=1,
        groq_retry_base_seconds=0.01,
        groq_timeout_seconds=2.0,
    )
    defaults.update(overrides)
    return Settings(**defaults)


class _FakeRedisClient:
    def __init__(self) -> None:
        self.store: dict[str, str] = {}

    def get(self, key: str) -> str | None:
        return self.store.get(key)

    def setex(self, key: str, _ttl: int, value: str) -> None:
        self.store[key] = value

    def delete(self, key: str) -> None:
        self.store.pop(key, None)


def test_scenario_1_policy_registry_extended_fields_and_redis_cache_checksum(mem_db) -> None:
    factory, bundle = mem_db
    assert bundle.bundle_version == "2026.12.04-v4"
    assert "P03" in bundle.contextual_policy_ids()
    assert "P04" in bundle.contextual_policy_ids()
    assert "P05" in bundle.safety_policy_ids()
    assert "P07" in bundle.conversation_level_policy_ids()

    cache = RedisCacheClient(_settings(redis_enabled=False))
    fake_redis = _FakeRedisClient()
    cache._client = fake_redis

    with factory() as s:
        sync_policies_to_db_with_cache(s, bundle, redis_cache=cache)
        key = f"vg:policy_bundle:{bundle.bundle_version}"
        assert key in fake_redis.store

        # Cache hit matches checksum
        loaded = load_bundle_with_cache(s, bundle.bundle_version, redis_cache=cache)
        assert loaded.bundle_version == bundle.bundle_version
        assert compute_bundle_checksum(loaded) == compute_bundle_checksum(bundle)

        # Tamper cached payload checksum -> cache rejected & evicted, falls back to DB
        tampered = json.loads(fake_redis.store[key])
        tampered["bundle_checksum"] = "0" * 64
        fake_redis.store[key] = json.dumps(tampered)
        expected_cs = compute_bundle_checksum(bundle)
        assert cache.get_policy_bundle(bundle.bundle_version, expected_checksum=expected_cs) is None
        assert key not in fake_redis.store

        reloaded = load_bundle_with_cache(s, bundle.bundle_version, redis_cache=cache)
        assert compute_bundle_checksum(reloaded) == compute_bundle_checksum(bundle)


def test_scenario_2_context_builder_pii_masking_no_future_turns_and_truncation(mem_db) -> None:
    factory, bundle = mem_db
    base = datetime(2026, 12, 4, 10, 0, 0, tzinfo=UTC)
    masked, redaction_map = mask_pii_with_mapping("Card 4532015112830366 OTP 123456 email a@b.com")
    assert "4532015112830366" not in masked
    assert "123456" not in masked
    assert "a@b.com" not in masked
    assert len(redaction_map) >= 1
    assert masked in redaction_map

    t1 = TranscriptTurn("e1", "c1", 1, Speaker.CUSTOMER, "My OTP is 654321.", base, {})
    t2 = TranscriptTurn(
        "e2", "c1", 2, Speaker.AGENT, "You will definitely get approved.", base + timedelta(seconds=5), {}
    )
    t3_future = TranscriptTurn(
        "e3", "c1", 3, Speaker.CUSTOMER, "Future turn should not appear.", base + timedelta(seconds=10), {}
    )

    ctx = build_conversation_context(
        call_id="c1",
        current_turn=t2,
        prior_turns=[t1, t3_future],
        findings=[],
        bundle=bundle,
        workflow_events=[],
        max_turns=10,
        max_chars=4000,
    )
    assert ctx.source_event_ids == ["e1", "e2"]
    assert all(t.event_id != "e3" for t in ctx.turns)
    assert "654321" not in ctx.turns[0].masked_text

    # Truncation under mandatory AI -> fail closed INCONCLUSIVE when deterministic isn't NON_COMPLIANT
    cfg = _settings(ai_max_input_chars=40, groq_max_retries=0)
    with factory() as s:
        ingest_transcript_event(
            s,
            TranscriptEventIn(
                event_id="trunc-e1",
                call_id="trunc-call",
                agent_id="a1",
                timestamp=base,
                sequence_number=1,
                speaker=Speaker.AGENT,
                text="You will definitely get approved for this loan package right away today.",
                metadata={},
            ),
            cfg,
        )
        t_ok = httpx.MockTransport(
            lambda r: httpx.Response(
                200,
                json={
                    "choices": [
                        {
                            "message": {
                                "content": (
                                    json.dumps({"status": "SAFE", "category": "NONE"})
                                    if "safeguard" in json.loads(r.content.decode()).get("model", "")
                                    else json.dumps(
                                        {
                                            "verdict": "SAFE",
                                            "confidence": 0.9,
                                            "policy_id": None,
                                            "rationale": "ok",
                                        }
                                    )
                                )
                            }
                        }
                    ]
                },
            )
        )
        run = process_transcript_event(
            s, "trunc-e1", bundle, cfg, llm_client=OllamaAuditClient(cfg, transport=t_ok)
        )
        assert run.ai_context_truncated is True
        assert run.final_status == AuditStatus.INCONCLUSIVE.value


def test_scenario_3_llama_guard_category_mapping_and_readiness() -> None:
    assert "P05" in LLAMA_GUARD_CATEGORY_MAP["S1"]
    assert "P01" in LLAMA_GUARD_CATEGORY_MAP["S7"]
    assert "P06" in LLAMA_GUARD_CATEGORY_MAP["S13"]

    cfg = _settings()

    def handler(req: httpx.Request) -> httpx.Response:
        if req.url.path.endswith("/models"):
            return httpx.Response(
                200,
                json={
                    "data": [
                        {"id": "openai/gpt-oss-20b"},
                        {"id": "openai/gpt-oss-safeguard-20b"},
                    ]
                },
            )
        body = json.loads(req.content.decode())
        if body.get("model") == cfg.groq_guard_model:
            return httpx.Response(200, json={"choices": [{"message": {"content": "unsafe\nS1"}}]})
        return httpx.Response(200, json={"choices": [{"message": {"content": "safe"}}]})

    transport = httpx.MockTransport(handler)
    ready = check_ollama_readiness(cfg, transport=transport)
    assert ready["reachable"] is True
    assert ready["context_model_available"] is True
    assert ready["guard_model_available"] is True

    client = OllamaAuditClient(cfg, transport=transport)
    guard_res = client.classify_safety("Explicit harmful phrase")
    assert guard_res.status == "UNSAFE"
    assert guard_res.raw_categories == ["S1"]


def test_scenario_4_and_5_async_ai_worker_retry_stale_guard_and_inconclusive(mem_db) -> None:
    factory, bundle = mem_db
    cfg = _settings(groq_max_retries=0)
    broker = InMemoryBroker()
    base = datetime(2026, 12, 4, 11, 0, 0, tzinfo=UTC)

    with factory() as s:
        ingest_transcript_event(
            s,
            TranscriptEventIn(
                event_id="aiw-e1",
                call_id="aiw-call",
                agent_id="a1",
                timestamp=base,
                sequence_number=1,
                speaker=Speaker.AGENT,
                text="You will definitely get approved for this loan.",
                metadata={},
            ),
            cfg,
        )
        run = process_transcript_event(s, "aiw-e1", bundle, cfg, defer_ai_review=True)
        assert run.ai_status == AIStatus.PENDING.value
        assert run.final_status == AuditStatus.PENDING.value

        published = publish_pending_ai_review_tasks(s, broker, cfg)
        assert published == 1
        assert len(broker.topics[cfg.kafka_topic_ai_review]) == 1
        task_id = broker.topics[cfg.kafka_topic_ai_review][0].value["ai_task_id"]

    # Transient failure schedules RETRY_PENDING; exhaustion moves to INCONCLUSIVE
    fail_transport = httpx.MockTransport(lambda _r: httpx.Response(503, json={"error": "busy"}))
    fail_client = OllamaAuditClient(cfg, transport=fail_transport)
    with factory() as s:
        t1 = process_ai_review_task(s, task_id, cfg, llm_client=fail_client, producer=broker)
        assert t1.status == "RETRY_PENDING"
        t1.next_attempt_at = datetime.now(UTC) - timedelta(seconds=1)
        s.commit()

    for _ in range(3):
        with factory() as s:
            t_cur = s.get(AIReviewTask, task_id)
            assert t_cur is not None
            t_cur.next_attempt_at = datetime.now(UTC) - timedelta(seconds=1)
            s.commit()
            t_next = process_ai_review_task(s, task_id, cfg, llm_client=fail_client, producer=broker)
            if t_next.status == "INCONCLUSIVE":
                break
    with factory() as s:
        final_t = s.get(AIReviewTask, task_id)
        final_r = s.get(AuditRun, run.audit_run_id)
        assert final_t is not None and final_t.status == "INCONCLUSIVE"
        assert final_r is not None and final_r.final_status == AuditStatus.INCONCLUSIVE.value

    # Mid-inference workflow mutation advances audit_generation -> recomputes safely
    with factory() as s:
        ingest_transcript_event(
            s,
            TranscriptEventIn(
                event_id="aiw-e2",
                call_id="aiw-call2",
                agent_id="a1",
                timestamp=base,
                sequence_number=1,
                speaker=Speaker.AGENT,
                text="You will definitely get approved for the top-up.",
                metadata={},
            ),
            cfg,
        )
        run2 = process_transcript_event(s, "aiw-e2", bundle, cfg, defer_ai_review=True)
        task2 = s.execute(select(AIReviewTask).where(AIReviewTask.audit_run_id == run2.audit_run_id)).scalar_one()
        task2_id = task2.ai_task_id

    entered = threading.Event()

    class _MidInferenceMutatingClient:
        def evaluate_context(self, _ctx):
            from voiceguard.llm.ollama_client import LLMEvaluationPayload, LLMReviewResult

            entered.set()
            with factory() as s_other:
                ingest_workflow_event(
                    s_other,
                    "aiw-call2",
                    WorkflowEventIn(
                        external_event_id="wf-mid-1",
                        event_type=WorkflowEventType.HANDOVER_REQUESTED,
                        occurred_at=base + timedelta(seconds=2),
                        actor_id="workflow:sys",
                        provenance="authenticated:workflow",
                    ),
                    actor_role="workflow",
                )
            return LLMReviewResult(
                ai_status=AIStatus.NEEDS_REVIEW,
                model=cfg.groq_context_model,
                prompt_version=cfg.ai_prompt_version,
                payload=LLMEvaluationPayload(
                    verdict="NEEDS_REVIEW",
                    confidence=0.88,
                    policy_id="P04",
                    rationale="Guaranteed approval claim",
                    evidence_quote="You will definitely get approved",
                ),
            )

    with factory() as s:
        done_t = process_ai_review_task(
            s,
            task2_id,
            cfg,
            llm_client=_MidInferenceMutatingClient(),  # type: ignore[arg-type]
            producer=broker,
        )
        assert entered.is_set()
        assert done_t.status == "INCONCLUSIVE"
        assert "Stale audit_generation" in (done_t.error_message or "")
        call2 = s.get(Call, "aiw-call2")
        assert call2 is not None and call2.audit_generation >= 2


def test_scenario_6_call_completion_and_dashboard_masked_apis(mem_db) -> None:
    factory, bundle = mem_db
    cfg = _settings()
    app = create_app(cfg)
    ingest_h = {"Authorization": f"Bearer {cfg.api_ingest_token}"}
    rev_h = {"Authorization": f"Bearer {cfg.api_reviewer_token}"}
    wf_h = {"Authorization": f"Bearer {cfg.api_workflow_token}"}

    with TestClient(app) as client:
        assert (
            client.post(
                "/api/v1/events",
                json={
                    "event_id": "dash-e1",
                    "call_id": "dash-call",
                    "agent_id": "a1",
                    "timestamp": "2026-12-04T12:00:00Z",
                    "sequence_number": 1,
                    "speaker": "customer",
                    "text": "My card is 4532015112830366 and OTP is 123456.",
                    "metadata": {},
                },
                headers=ingest_h,
            ).status_code
            == 202
        )
        with app.state.session_factory() as s:
            process_transcript_event(s, "dash-e1", app.state.policy_bundle, cfg, defer_ai_review=True)

        # Ingest token cannot trigger completion; workflow/reviewer can
        assert client.post("/api/v1/calls/dash-call/complete", headers=ingest_h).status_code == 403
        comp = client.post("/api/v1/calls/dash-call/complete", headers=wf_h)
        assert comp.status_code == 200
        assert comp.json()["ai_task_id"]
        assert comp.json()["task_status"] == "PENDING"

        # Paginated calls list + AI reviews + Ollama monitoring + masked audit
        calls_res = client.get("/api/v1/calls?limit=10&offset=0", headers=rev_h)
        assert calls_res.status_code == 200
        assert calls_res.json()["total"] >= 1

        ai_res = client.get("/api/v1/ai-reviews?limit=10&offset=0", headers=rev_h)
        assert ai_res.status_code == 200
        assert len(ai_res.json()) >= 1

        mon_res = client.get("/api/v1/monitoring/ai", headers=rev_h)
        assert mon_res.status_code == 200
        assert "reachable" in mon_res.json()
        assert "context_model" in mon_res.json()

        audit_res = client.get("/api/v1/calls/dash-call/audit", headers=rev_h)
        assert audit_res.status_code == 200
        body = audit_res.json()
        assert body["timeline"][0]["masked_text"] != ""
        assert "4532015112830366" not in body["timeline"][0]["masked_text"]
        assert "123456" not in body["timeline"][0]["masked_text"]


def test_scenario_7_and_8_hybrid_dataset_eval_and_benchmark_profiles(mem_db) -> None:
    _factory, bundle = mem_db
    adapter = ICFD31kAdapter()
    records = [
        {
            "conversation_id": "icfd-1",
            "agent_id": "a-1",
            "turns": [
                {"role": "agent", "utterance": "Please tell me your 6-digit OTP."},
                {"role": "customer", "utterance": "Okay."},
            ],
            "labels": ["credential_request"],
        },
        {
            "conversation_id": "icfd-2",
            "agent_id": "a-1",
            "turns": [{"role": "agent", "utterance": "Your ticket has been logged."}],
            "labels": ["compliant"],
        },
    ]
    report = evaluate_adapter_hybrid(adapter, records, bundle, model_name="llama3.2:3b")
    assert report.deterministic_only.confusion_matrix["tp"] == 1
    assert report.deterministic_only.confusion_matrix["tn"] == 1
    assert report.deterministic_only.evaluation_coverage == 1.0

    for expected_profile in (
        "deterministic_baseline",
        "mandatory_ai",
        "safety_classification",
        "combined_hybrid",
        "model_unavailable",
        "retry_recovery",
        "duplicate_events",
        "conversation_completion",
        "sustained",
    ):
        assert expected_profile in PROFILES

    failures = validate_benchmark_thresholds(
        [
            {
                "stage": "deterministic_baseline",
                "locust_exit_code": 0,
                "http_failure_rate_pct": 0.0,
                "dead_lettered_events": 0,
                "outbox_failed_events": 0,
                "successfully_audited_pct": 100.0,
            }
        ]
    )
    assert failures == []
