"""Unit and failure-mode tests for Groq Cloud API client."""

import json

import httpx

from voiceguard.config import Settings
from voiceguard.llm.groq_client import GroqAuditClient, check_ai_readiness
from voiceguard.schemas.events import AIStatus


def _groq_settings(**overrides) -> Settings:
    defaults = {
        "ai_provider": "groq",
        "ai_enabled": True,
        "ai_required": True,
        "groq_api_key": "gsk_test_secret_value_do_not_leak",
        "groq_base_url": "https://api.groq.com/openai/v1",
        "groq_context_model": "openai/gpt-oss-20b",
        "groq_guard_model": "openai/gpt-oss-safeguard-20b",
        "groq_guard_enabled": True,
        "groq_max_retries": 2,
        "groq_retry_base_seconds": 0.01,
        "groq_retry_max_seconds": 0.05,
    }
    defaults.update(overrides)
    return Settings(**defaults)


def test_missing_api_key_fails_closed_and_readiness_never_exposes_key() -> None:
    settings = _groq_settings(groq_api_key="")
    readiness = check_ai_readiness(settings)
    assert readiness["provider"] == "groq"
    assert readiness["reachable"] is False
    assert readiness["api_key_configured"] is False
    assert "GROQ_API_KEY" in str(readiness["error"])

    client = GroqAuditClient(settings)
    res = client.evaluate_ambiguous_turn("agent", "Hello world", ["P01"], event_id="evt-1")
    assert res.ai_status == AIStatus.FAILED
    assert "GROQ_API_KEY" in (res.error or "")


def test_readiness_checks_models_endpoint() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.path.endswith("/models")
        assert request.headers["Authorization"] == "Bearer gsk_test_secret_value_do_not_leak"
        return httpx.Response(
            200,
            json={
                "data": [
                    {"id": "openai/gpt-oss-20b"},
                    {"id": "openai/gpt-oss-safeguard-20b"},
                ]
            },
        )

    settings = _groq_settings()
    readiness = check_ai_readiness(settings, transport=httpx.MockTransport(handler))
    assert readiness["reachable"] is True
    assert readiness["api_key_configured"] is True
    assert readiness["context_model_available"] is True
    assert readiness["guard_model_available"] is True
    assert readiness["guard_model_preview"] is True
    assert "gsk_test_secret_value_do_not_leak" not in json.dumps(readiness)


def test_auth_401_fails_without_retry_and_never_leaks_key() -> None:
    calls = {"count": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        calls["count"] += 1
        return httpx.Response(401, json={"error": {"message": "Invalid API Key"}})

    client = GroqAuditClient(_groq_settings(), transport=httpx.MockTransport(handler))
    res = client.evaluate_ambiguous_turn("agent", "test turn", ["P01"], event_id="evt-1")
    assert calls["count"] == 1
    assert res.ai_status == AIStatus.FAILED
    assert "401" in (res.error or "")
    assert "gsk_test_secret_value_do_not_leak" not in (res.error or "")


def test_rate_limit_429_respects_retry_after_and_recovers() -> None:
    calls = {"count": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        calls["count"] += 1
        body = json.loads(request.content.decode())
        if body["model"] == "openai/gpt-oss-20b" and calls["count"] == 1:
            return httpx.Response(
                429,
                headers={"Retry-After": "0.01"},
                json={"error": {"message": "Rate limit reached (RPM)"}},
            )
        if body["model"] == "openai/gpt-oss-20b":
            return httpx.Response(
                200,
                json={
                    "choices": [
                        {
                            "message": {
                                "content": json.dumps(
                                    {
                                        "verdict": "VIOLATION",
                                        "confidence": 0.92,
                                        "policy_id": "P01",
                                        "evidence_quote": "your SSN is 123-45-6789",
                                        "rationale": "Explicit PII disclosure",
                                    }
                                )
                            }
                        }
                    ],
                    "usage": {"prompt_tokens": 120, "completion_tokens": 45, "total_tokens": 165},
                },
            )
        return httpx.Response(
            200,
            json={
                "choices": [
                    {
                        "message": {
                            "content": json.dumps(
                                {
                                    "status": "UNSAFE",
                                    "category": "S7",
                                    "evidence": "your SSN is 123-45-6789",
                                    "rationale": "Privacy exposure",
                                    "human_review_required": True,
                                }
                            )
                        }
                    }
                ],
                "usage": {"prompt_tokens": 80, "completion_tokens": 30, "total_tokens": 110},
            },
        )

    client = GroqAuditClient(_groq_settings(), transport=httpx.MockTransport(handler))
    res = client.evaluate_ambiguous_turn("agent", "your SSN is 123-45-6789", ["P01"], event_id="evt-1")
    assert calls["count"] == 3  # 429 + context retry + safeguard
    assert res.ai_status == AIStatus.VIOLATION_SUSPECTED
    assert res.rate_limited is True
    assert res.total_tokens == 165
    assert res.guard_status == "UNSAFE"
    assert res.guard_result is not None
    assert "P01" in res.guard_result.mapped_policies


def test_daily_quota_429_does_not_burn_retries() -> None:
    calls = {"count": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        calls["count"] += 1
        return httpx.Response(
            429,
            json={"error": {"message": "Rate limit reached for tokens per day (TPD)"}},
        )

    client = GroqAuditClient(_groq_settings(groq_max_retries=3), transport=httpx.MockTransport(handler))
    res = client.evaluate_ambiguous_turn("agent", "test turn", ["P01"], event_id="evt-1")
    assert calls["count"] == 1
    assert res.ai_status == AIStatus.FAILED
    assert res.rate_limited is True


def test_malformed_json_returns_inconclusive() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={"choices": [{"message": {"content": "not valid json"}}], "usage": {"total_tokens": 10}},
        )

    client = GroqAuditClient(_groq_settings(), transport=httpx.MockTransport(handler))
    res = client.evaluate_ambiguous_turn("agent", "test turn", ["P01"], event_id="evt-1")
    assert res.ai_status == AIStatus.INCONCLUSIVE
    assert "Invalid JSON" in (res.error or "")


def test_timeout_returns_ai_status_timeout() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ReadTimeout("timed out")

    client = GroqAuditClient(_groq_settings(groq_max_retries=0), transport=httpx.MockTransport(handler))
    res = client.evaluate_ambiguous_turn("agent", "test turn", ["P01"], event_id="evt-1")
    assert res.ai_status == AIStatus.TIMEOUT
