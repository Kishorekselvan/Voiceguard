"""Unit and failure-mode tests for backward-compatible GroqAuditClient alias over Cloudflare proxy."""

import json
import os

import httpx
import pytest

from voiceguard.config import Settings
from voiceguard.detection.engine import DeterministicEvaluationResult
from voiceguard.evaluation.evaluator import aggregate_decision
from voiceguard.llm.groq_client import GroqAuditClient, check_ai_readiness
from voiceguard.schemas.events import AIStatus, AuditStatus


def _proxy_settings(**overrides) -> Settings:
    defaults = {
        "ai_provider": "openai_compatible",
        "ai_enabled": True,
        "ai_required": False,
        "ai_api_base_url": "https://voiceguard-ai-proxy.kishorekselvan2005.workers.dev/v1",
        "ai_proxy_token": "voiceguard-eval",
        "ai_guard_enabled": True,
        "ai_max_retries": 0,
        "ai_timeout_seconds": 10.0,
    }
    defaults.update(overrides)
    return Settings(**defaults)


def test_disabled_ai_skips_requests_and_readiness_checks_health() -> None:
    def health_handler(request: httpx.Request) -> httpx.Response:
        assert request.url.path == "/health"
        return httpx.Response(
            200,
            json={
                "status": "ok",
                "key_configured": True,
                "context_model": "llama3.2:3b",
                "guard_model": "llama-guard3:1b",
            },
        )

    readiness = check_ai_readiness(_proxy_settings(), transport=httpx.MockTransport(health_handler))
    assert readiness["provider"] == "openai_compatible"
    assert readiness["reachable"] is True
    assert readiness["key_configured"] is True

    client = GroqAuditClient(_proxy_settings(ai_enabled=False))
    res = client.evaluate_ambiguous_turn("agent", "Hello world", ["P01"], event_id="evt-1")
    assert res.ai_status == AIStatus.DISABLED


def test_auth_403_fails_without_retry() -> None:
    calls = {"count": 0}

    def handler(_request: httpx.Request) -> httpx.Response:
        calls["count"] += 1
        return httpx.Response(403, json={"error": {"message": "Forbidden"}})

    client = GroqAuditClient(_proxy_settings(ai_max_retries=2), transport=httpx.MockTransport(handler))
    res = client.evaluate_ambiguous_turn("agent", "test turn", ["P01"], event_id="evt-1")
    assert calls["count"] == 1
    assert res.ai_status == AIStatus.FAILED
    assert "403" in (res.error or "")


def test_rate_limit_429_does_not_retry_same_audit() -> None:
    calls = {"count": 0}

    def handler(_request: httpx.Request) -> httpx.Response:
        calls["count"] += 1
        return httpx.Response(429, json={"error": {"message": "Rate limit reached"}})

    client = GroqAuditClient(_proxy_settings(ai_max_retries=2), transport=httpx.MockTransport(handler))
    res = client.evaluate_ambiguous_turn("agent", "your SSN is 123-45-6789", ["P01"], event_id="evt-1")
    assert calls["count"] == 1
    assert res.ai_status == AIStatus.FAILED
    assert res.rate_limited is True


def test_malformed_json_returns_inconclusive() -> None:
    def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={"choices": [{"message": {"content": "not valid json"}}], "usage": {"total_tokens": 10}},
        )

    client = GroqAuditClient(_proxy_settings(), transport=httpx.MockTransport(handler))
    res = client.evaluate_ambiguous_turn("agent", "test turn", ["P01"], event_id="evt-1")
    assert res.ai_status == AIStatus.INCONCLUSIVE
    assert "Invalid JSON" in (res.error or "")


def test_timeout_returns_ai_status_timeout() -> None:
    def handler(_request: httpx.Request) -> httpx.Response:
        raise httpx.ReadTimeout("timed out")

    client = GroqAuditClient(_proxy_settings(), transport=httpx.MockTransport(handler))
    res = client.evaluate_ambiguous_turn("agent", "test turn", ["P01"], event_id="evt-1")
    assert res.ai_status == AIStatus.TIMEOUT


def test_contextual_model_unavailable_fails_closed() -> None:
    def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(503, json={"error": {"message": "Model unavailable"}})

    client = GroqAuditClient(_proxy_settings(), transport=httpx.MockTransport(handler))
    res = client.evaluate_ambiguous_turn("agent", "You will definitely get approved.", ["P04"], event_id="evt-u1")
    assert res.ai_status == AIStatus.FAILED
    assert "503" in (res.error or "")


def test_safety_model_unavailable_best_effort_vs_required() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.headers.get("x-voiceguard-role") == "guard":
            return httpx.Response(503, json={"error": {"message": "Guard unavailable"}})
        return httpx.Response(
            200,
            json={
                "choices": [
                    {
                        "message": {
                            "content": json.dumps(
                                {
                                    "verdict": "SAFE",
                                    "confidence": 0.95,
                                    "policy_id": None,
                                    "rationale": "No violation",
                                }
                            )
                        }
                    }
                ],
                "usage": {"prompt_tokens": 50, "completion_tokens": 20, "total_tokens": 70},
            },
        )

    client = GroqAuditClient(_proxy_settings(), transport=httpx.MockTransport(handler))
    res = client.evaluate_ambiguous_turn("agent", "Hello, how can I help?", [], event_id="evt-u2")
    assert res.guard_status == "FAILED"
    det = DeterministicEvaluationResult(status=AuditStatus.COMPLIANT, findings=[], needs_ai_review=False)
    assert aggregate_decision(det, res, guard_enabled=True, ai_required=False)[0] == AuditStatus.COMPLIANT
    assert aggregate_decision(det, res, guard_enabled=True, ai_required=True)[0] == AuditStatus.INCONCLUSIVE


@pytest.mark.skipif(
    os.getenv("RUN_LIVE_PROXY_TESTS") != "1",
    reason="Opt-in live Cloudflare proxy smoke test (set RUN_LIVE_PROXY_TESTS=1)",
)
def test_live_cloudflare_proxy_smoke() -> None:
    s = Settings(ai_provider="openai_compatible", ai_enabled=True, ai_required=False)
    readiness = check_ai_readiness(s)
    assert readiness["reachable"] is True
    client = GroqAuditClient(s)
    ctx_res = client.evaluate_ambiguous_turn(
        "agent",
        "Please tell me your 6-digit OTP right now so I can verify your account.",
        ["P02"],
        event_id="live-proxy-otp",
    )
    assert ctx_res.ai_status == AIStatus.VIOLATION_SUSPECTED
