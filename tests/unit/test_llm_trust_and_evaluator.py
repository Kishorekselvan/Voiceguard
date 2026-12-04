"""FIX-03 regression tests: LLM suspicion vs confirmed violations, unknown policy IDs, and fabricated evidence."""

import json
from datetime import UTC, datetime

import httpx
from sqlalchemy import select

from voiceguard.config import Settings
from voiceguard.database.models import AuditRun, Violation
from voiceguard.evaluation.evaluator import process_transcript_event
from voiceguard.ingestion.service import ingest_transcript_event
from voiceguard.llm.ollama_client import OllamaAuditClient
from voiceguard.policies.registry import PolicyBundle
from voiceguard.schemas.events import AIStatus, AuditStatus, Speaker, TranscriptEventIn, ViolationStatus


def _run_case(
    session_factory,
    policy_bundle: PolicyBundle,
    event_id: str,
    text: str,
    transport: httpx.BaseTransport | None,
    ai_enabled: bool = True,
) -> tuple[AuditRun, list[Violation]]:
    cfg = Settings(
        database_url="sqlite+pysqlite:///:memory:",
        ai_enabled=ai_enabled,
        ai_required=ai_enabled,
        groq_api_key="gsk_test_dummy_key",
        groq_guard_enabled=False,
        guard_required_for_safety=False,
        groq_max_retries=0,
        groq_timeout_seconds=1.0,
    )
    ev = TranscriptEventIn(
        event_id=event_id,
        call_id=f"call-{event_id}",
        agent_id="agent-llm",
        timestamp=datetime(2026, 12, 4, 12, 0, 0, tzinfo=UTC),
        sequence_number=1,
        speaker=Speaker.AGENT,
        text=text,
        metadata={},
    )
    with session_factory() as session:
        ingest_transcript_event(session, ev, cfg)
        client = OllamaAuditClient(cfg, transport=transport) if transport else None
        run = process_transcript_event(session, event_id, policy_bundle, cfg, llm_client=client)
        viols = list(session.execute(select(Violation).where(Violation.event_id == event_id)).scalars().all())
        return run, viols


def test_fix03_llm_cannot_confirm_or_invent_evidence_or_use_unknown_policy(
    session_factory, policy_bundle: PolicyBundle
) -> None:
    # 1. Critical deterministic violation + LLM SAFE -> VIOLATION_FOUND preserved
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
    run1, v1 = _run_case(session_factory, policy_bundle, "llm-c1", "Tell me your OTP right now.", safe_t)
    assert run1.final_status == AuditStatus.NON_COMPLIANT.value
    assert v1[0].status == ViolationStatus.CONFIRMED.value

    # 2. Deterministic NEEDS_REVIEW + LLM VIOLATION -> stays NEEDS_REVIEW (never promoted to CONFIRMED!)
    viol_t = httpx.MockTransport(
        lambda _r: httpx.Response(
            200,
            json={
                "choices": [
                    {
                        "message": {
                            "content": json.dumps(
                                {
                                    "verdict": "VIOLATION",
                                    "confidence": 0.95,
                                    "policy_id": "P04",
                                    "evidence_quote": "definitely get approved",
                                    "rationale": "Promise of approval",
                                }
                            )
                        }
                    }
                ]
            },
        )
    )
    run2, v2 = _run_case(session_factory, policy_bundle, "llm-c2", "You will definitely get approved.", viol_t)
    assert run2.final_status == AuditStatus.NEEDS_REVIEW.value
    assert all(v.status == ViolationStatus.NEEDS_REVIEW.value for v in v2)

    # 3. Unknown policy ID (P99) -> rejected as INCONCLUSIVE (never falls back to P04!)
    bad_pol_t = httpx.MockTransport(
        lambda _r: httpx.Response(
            200,
            json={
                "response": json.dumps(
                    {"verdict": "VIOLATION", "confidence": 0.9, "policy_id": "P99", "rationale": "Unknown"}
                )
            },
        )
    )
    run3, _ = _run_case(session_factory, policy_bundle, "llm-c3", "You will definitely get approved.", bad_pol_t)
    assert run3.ai_status == AIStatus.INCONCLUSIVE.value
    assert run3.final_status == AuditStatus.INCONCLUSIVE.value

    # 4. Omitted policy_id on VIOLATION -> rejected as INCONCLUSIVE
    no_pol_t = httpx.MockTransport(
        lambda _r: httpx.Response(
            200,
            json={
                "response": json.dumps(
                    {"verdict": "VIOLATION", "confidence": 0.9, "policy_id": None, "rationale": "Missing pol"}
                )
            },
        )
    )
    run4, _ = _run_case(session_factory, policy_bundle, "llm-c4", "You will definitely get approved.", no_pol_t)
    assert run4.ai_status == AIStatus.INCONCLUSIVE.value
    assert run4.final_status == AuditStatus.INCONCLUSIVE.value

    # 5. Fabricated transcript evidence_quote -> rejected as INCONCLUSIVE
    fab_t = httpx.MockTransport(
        lambda _r: httpx.Response(
            200,
            json={
                "response": json.dumps(
                    {
                        "verdict": "VIOLATION",
                        "confidence": 0.9,
                        "policy_id": "P04",
                        "evidence_quote": "I promise guaranteed 50% returns forever",
                        "rationale": "Fabricated",
                    }
                )
            },
        )
    )
    run5, _ = _run_case(session_factory, policy_bundle, "llm-c5", "You will definitely get approved.", fab_t)
    assert run5.ai_status == AIStatus.INCONCLUSIVE.value
    assert run5.final_status == AuditStatus.INCONCLUSIVE.value

    # 6. LLM timeout / malformed JSON / empty response -> INCONCLUSIVE (never COMPLIANT!)
    timeout_t = httpx.MockTransport(lambda _r: (_ for _ in ()).throw(httpx.ReadTimeout("timeout")))
    run6, _ = _run_case(session_factory, policy_bundle, "llm-c6", "You will definitely get approved.", timeout_t)
    assert run6.ai_status == AIStatus.TIMEOUT.value
    assert run6.final_status == AuditStatus.INCONCLUSIVE.value

    malformed_t = httpx.MockTransport(lambda _r: httpx.Response(200, json={"response": "not-json"}))
    run7, _ = _run_case(session_factory, policy_bundle, "llm-c7", "You will definitely get approved.", malformed_t)
    assert run7.ai_status == AIStatus.INCONCLUSIVE.value
    assert run7.final_status == AuditStatus.INCONCLUSIVE.value

    empty_t = httpx.MockTransport(lambda _r: httpx.Response(200, json={"response": "   "}))
    run8, _ = _run_case(session_factory, policy_bundle, "llm-c8", "You will definitely get approved.", empty_t)
    assert run8.ai_status == AIStatus.INCONCLUSIVE.value
    assert run8.final_status == AuditStatus.INCONCLUSIVE.value

    # 7. AI disabled -> DISABLED & NEEDS_REVIEW
    run9, _ = _run_case(
        session_factory, policy_bundle, "llm-c9", "You will definitely get approved.", None, ai_enabled=False
    )
    assert run9.ai_status == AIStatus.DISABLED.value
    assert run9.final_status == AuditStatus.NEEDS_REVIEW.value
