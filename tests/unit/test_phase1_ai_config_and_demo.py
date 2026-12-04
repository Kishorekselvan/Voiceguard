"""Phase 1 tests: AI_ENABLED master switch, evaluator preflight, and demo redaction/live-AI assertions."""

import copy
import json
from datetime import UTC, datetime
from pathlib import Path

import httpx
import pytest
from scripts.run_demo import validate_demo_results

from voiceguard.config import Settings, validate_evaluator_preflight, validate_runtime_config
from voiceguard.evaluation.evaluator import process_transcript_event
from voiceguard.ingestion.service import ingest_transcript_event
from voiceguard.llm.groq_client import GroqAuditClient
from voiceguard.policies.registry import PolicyBundle
from voiceguard.schemas.events import AIStatus, Speaker, TranscriptEventIn


def test_ai_disabled_prevents_api_calls_even_when_ai_required_true(
    session_factory, policy_bundle: PolicyBundle
) -> None:
    calls = {"count": 0}

    def fail_if_called(_req: httpx.Request) -> httpx.Response:
        calls["count"] += 1
        raise AssertionError("Groq API must never be called when AI_ENABLED=false")

    cfg = Settings(
        database_url="sqlite+pysqlite:///:memory:",
        ai_enabled=False,
        ai_required=True,
        groq_api_key="",
    )
    client = GroqAuditClient(cfg, transport=httpx.MockTransport(fail_if_called))
    res = client.evaluate_ambiguous_turn("agent", "You will definitely get approved.", ["P04"])
    assert res.ai_status == AIStatus.DISABLED
    guard_res = client.classify_safety("Give me your OTP")
    assert guard_res.status == "FAILED"
    assert calls["count"] == 0

    with session_factory() as s:
        ingest_transcript_event(
            s,
            TranscriptEventIn(
                event_id="p1-disabled-e1",
                call_id="p1-disabled-call",
                agent_id="a1",
                timestamp=datetime(2026, 12, 4, 12, 0, 0, tzinfo=UTC),
                sequence_number=1,
                speaker=Speaker.AGENT,
                text="You will definitely get approved.",
                metadata={},
            ),
            cfg,
        )
        run = process_transcript_event(s, "p1-disabled-e1", policy_bundle, cfg, llm_client=client)
        assert run.ai_status == AIStatus.DISABLED.value
        assert calls["count"] == 0


def test_ai_enabled_requires_groq_key_and_preflight_checks() -> None:
    # ai_enabled=False with ai_required=True does NOT require GROQ_API_KEY in prod validation
    validate_runtime_config(
        Settings(
            app_env="production",
            auth_enabled=True,
            api_ingest_token="uniq-ingest-token-1234",
            api_reviewer_token="uniq-reviewer-token-1234",
            api_workflow_token="uniq-workflow-token-1234",
            database_url="postgresql+psycopg://prod:strongpass@db:5432/vg",
            redis_enabled=True,
            rate_limit_fail_closed=True,
            ai_enabled=False,
            ai_required=True,
            groq_api_key="",
        )
    )

    with pytest.raises(ValueError, match="GROQ_API_KEY"):
        validate_runtime_config(
            Settings(
                app_env="production",
                auth_enabled=True,
                api_ingest_token="uniq-ingest-token-1234",
                api_reviewer_token="uniq-reviewer-token-1234",
                api_workflow_token="uniq-workflow-token-1234",
                database_url="postgresql+psycopg://prod:strongpass@db:5432/vg",
                redis_enabled=True,
                rate_limit_fail_closed=True,
                ai_enabled=True,
                ai_required=False,
                groq_api_key="",
            )
        )

    with pytest.raises(ValueError, match="GROQ_API_KEY is not configured"):
        validate_evaluator_preflight(Settings(ai_enabled=True, ai_required=True, groq_api_key=""))

    with pytest.raises(ValueError, match="AI_ENABLED must be true"):
        validate_evaluator_preflight(Settings(ai_enabled=False, ai_required=True, groq_api_key="gsk_dummy"))

    with pytest.raises(ValueError, match="AI_REQUIRED must be true"):
        validate_evaluator_preflight(Settings(ai_enabled=True, ai_required=False, groq_api_key="gsk_dummy"))

    validate_evaluator_preflight(
        Settings(ai_provider="groq", ai_enabled=True, ai_required=True, groq_api_key="gsk_dummy")
    )


def test_demo_redacted_evidence_and_live_ai_assertions() -> None:
    scenarios = json.loads(Path("data/samples/synthetic_conversations.json").read_text(encoding="utf-8"))
    completed = {}
    for sc in scenarios:
        cid = sc["events"][0]["call_id"]
        viols = []
        for idx, exp in enumerate(sc["expected_violations"]):
            target_ev = next(ev for ev in sc["events"] if exp["evidence_substring"].lower() in ev["text"].lower())
            pos = target_ev["text"].lower().index(exp["evidence_substring"].lower())
            ev_text = target_ev["text"][pos : pos + len(exp["evidence_substring"])]
            if exp["policy_id"] == "P01":
                ev_text = "[REDACTED_CARD]"
            viols.append(
                {
                    "violation_id": f"v-{cid}-{idx}",
                    "event_id": target_ev["event_id"],
                    "rule_id": f"R-{idx}",
                    "policy_id": exp["policy_id"],
                    "severity": exp["severity"],
                    "status": exp["status"],
                    "speaker": exp["speaker"],
                    "evidence_text": ev_text,
                    "start_offset": pos,
                    "end_offset": pos + len(exp["evidence_substring"]),
                }
            )
        completed[cid] = {
            "call": {
                "status": sc["expected_call_status"],
                "last_processed_sequence": len(sc["events"]),
            },
            "audit_runs": [
                {
                    "event_id": ev["event_id"],
                    "ai_model": "openai/gpt-oss-20b",
                    "ai_status": (
                        "VIOLATION_SUSPECTED" if sc["expected_call_status"] == "NEEDS_REVIEW" else "SKIPPED"
                    ),
                    "ai_guard_status": "SAFE" if sc["expected_call_status"] == "NEEDS_REVIEW" else None,
                }
                for ev in sc["events"]
            ],
            "violations": viols,
        }

    monitoring_ok = {
        "provider": "groq",
        "reachable": True,
        "api_key_configured": True,
        "context_model": "openai/gpt-oss-20b",
        "context_model_available": True,
        "guard_model": "openai/gpt-oss-safeguard-20b",
        "guard_model_available": True,
    }
    assert validate_demo_results(scenarios, completed, require_live_ai=True, monitoring_ai=monitoring_ok) == []

    # Replay / disabled AI cannot satisfy mandatory live evaluation assertions
    replay_completed = copy.deepcopy(completed)
    for detail in replay_completed.values():
        for run in detail["audit_runs"]:
            run["ai_model"] = "replay-fixture"
            run["ai_guard_status"] = None
    live_failures = validate_demo_results(
        scenarios, replay_completed, require_live_ai=True, monitoring_ai=monitoring_ok
    )
    assert any("[LIVE_AI]" in f for f in live_failures)
