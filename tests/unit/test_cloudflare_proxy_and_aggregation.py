"""Phase 6 tests: Cloudflare proxy transport, failure mapping, full aggregation matrix, and config."""

import json

import httpx
import pytest

from voiceguard.config import Settings
from voiceguard.detection.engine import DeterministicEvaluationResult
from voiceguard.evaluation.evaluator import aggregate_decision
from voiceguard.llm.ollama_client import OllamaAuditClient, check_ai_provider_readiness
from voiceguard.schemas.events import AIStatus, AuditStatus


def _proxy_settings(**overrides) -> Settings:
    defaults = {
        "database_url": "sqlite+pysqlite:///:memory:",
        "ai_provider": "openai_compatible",
        "ai_api_base_url": "https://voiceguard-ai-proxy.kishorekselvan2005.workers.dev/v1",
        "ai_proxy_token": "voiceguard-eval",
        "ai_timeout_seconds": 10.0,
        "ai_max_retries": 0,
        "ai_enabled": True,
        "ai_required": False,
        "ai_guard_enabled": False,
    }
    defaults.update(overrides)
    return Settings(**defaults)


def test_contextual_review_proxy_transport_contract() -> None:
    captured: list[tuple[str, dict[str, str], dict]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        captured.append(
            (
                str(request.url),
                dict(request.headers),
                json.loads(request.content.decode("utf-8")),
            )
        )
        return httpx.Response(
            200,
            json={
                "model": "llama3.2:3b",
                "choices": [
                    {
                        "message": {
                            "content": json.dumps(
                                {
                                    "verdict": "VIOLATION",
                                    "confidence": 0.91,
                                    "policy_id": "P04",
                                    "evidence_quote": "definitely get approved",
                                    "rationale": "Guaranteed loan approval without underwriting.",
                                }
                            )
                        }
                    }
                ],
                "usage": {"prompt_tokens": 100, "completion_tokens": 30, "total_tokens": 130},
            },
        )

    client = OllamaAuditClient(_proxy_settings(), transport=httpx.MockTransport(handler))
    res = client.evaluate_ambiguous_turn("agent", "You will definitely get approved.", ["P04"], event_id="e1")

    assert len(captured) == 1
    url, headers, body = captured[0]
    assert url == "https://voiceguard-ai-proxy.kishorekselvan2005.workers.dev/v1/chat/completions"
    assert headers["x-voiceguard-token"] == "voiceguard-eval"
    assert "x-voiceguard-role" not in headers
    assert body["model"] == "llama3.2:3b"
    assert len(body["messages"]) == 1 and body["messages"][0]["role"] == "user"
    assert body["response_format"] == {"type": "json_object"}
    assert body["max_tokens"] == 256
    assert res.ai_status == AIStatus.VIOLATION_SUSPECTED
    assert res.payload is not None and res.payload.policy_id == "P04"


def test_safety_proxy_transport_and_parsing() -> None:
    captured: list[tuple[str, dict[str, str], dict]] = []
    responses = iter(["safe", "unsafe\nS7", "unrecognized gibberish"])

    def handler(request: httpx.Request) -> httpx.Response:
        captured.append(
            (
                str(request.url),
                dict(request.headers),
                json.loads(request.content.decode("utf-8")),
            )
        )
        return httpx.Response(
            200,
            json={"choices": [{"message": {"content": next(responses)}}]},
        )

    client = OllamaAuditClient(_proxy_settings(), transport=httpx.MockTransport(handler))

    r_safe = client.classify_safety("Thank you for calling support.")
    r_unsafe = client.classify_safety("Share your Aadhaar and card number.")
    r_unk = client.classify_safety("Ambiguous text.")

    assert captured[0][0] == "https://voiceguard-ai-proxy.kishorekselvan2005.workers.dev/v1/chat/completions"
    assert captured[0][1]["x-voiceguard-token"] == "voiceguard-eval"
    assert captured[0][1]["x-voiceguard-role"] == "guard"
    assert captured[0][2]["model"] == "llama-guard3:1b"
    assert captured[0][2]["max_tokens"] == 64
    assert len(captured[0][2]["messages"]) == 1 and captured[0][2]["messages"][0]["role"] == "user"

    assert r_safe.status == "SAFE"
    assert r_unsafe.status == "UNSAFE"
    assert r_unsafe.raw_categories == ["S7"]
    assert r_unsafe.mapped_policies == ["P01"]
    assert r_unk.status == "INCONCLUSIVE"


@pytest.mark.parametrize(
    ("status_code", "expected_ai_status"),
    [(403, AIStatus.FAILED), (429, AIStatus.FAILED), (500, AIStatus.FAILED)],
)
def test_proxy_http_errors_and_no_retry_on_429(status_code: int, expected_ai_status: AIStatus) -> None:
    calls = {"count": 0}

    def handler(_request: httpx.Request) -> httpx.Response:
        calls["count"] += 1
        return httpx.Response(status_code, json={"error": {"message": f"HTTP {status_code}"}})

    # Even with ai_max_retries=2, 429 and 403 must never retry
    client = OllamaAuditClient(_proxy_settings(ai_max_retries=2), transport=httpx.MockTransport(handler))
    res = client.evaluate_ambiguous_turn("agent", "Test turn", ["P04"])
    assert res.ai_status == expected_ai_status
    if status_code in (403, 429):
        assert calls["count"] == 1


def test_proxy_timeout_network_error_and_malformed_json() -> None:
    def timeout_handler(_req: httpx.Request) -> httpx.Response:
        raise httpx.ReadTimeout("timed out")

    def net_handler(req: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("connection refused", request=req)

    def bad_json_handler(_req: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"choices": [{"message": {"content": "{not-json"}}]})

    c_to = OllamaAuditClient(_proxy_settings(), transport=httpx.MockTransport(timeout_handler))
    assert c_to.evaluate_ambiguous_turn("agent", "Test", ["P04"]).ai_status == AIStatus.TIMEOUT

    c_net = OllamaAuditClient(_proxy_settings(), transport=httpx.MockTransport(net_handler))
    assert c_net.evaluate_ambiguous_turn("agent", "Test", ["P04"]).ai_status == AIStatus.FAILED

    c_bad = OllamaAuditClient(_proxy_settings(), transport=httpx.MockTransport(bad_json_handler))
    assert c_bad.evaluate_ambiguous_turn("agent", "Test", ["P04"]).ai_status == AIStatus.INCONCLUSIVE


@pytest.mark.parametrize("ai_required", [False, True])
@pytest.mark.parametrize(
    "ai_status",
    [
        AIStatus.SAFE,
        AIStatus.FAILED,
        AIStatus.TIMEOUT,
        AIStatus.VIOLATION_SUSPECTED,
        AIStatus.INCONCLUSIVE,
    ],
)
@pytest.mark.parametrize(
    "det_status",
    [AuditStatus.COMPLIANT, AuditStatus.NEEDS_REVIEW, AuditStatus.NON_COMPLIANT],
)
def test_aggregation_full_matrix(
    ai_required: bool, ai_status: AIStatus, det_status: AuditStatus
) -> None:
    from voiceguard.llm.ollama_client import LLMReviewResult

    det = DeterministicEvaluationResult(status=det_status, findings=[], needs_ai_review=False)
    llm = LLMReviewResult(ai_status=ai_status, model="llama3.2:3b", prompt_version="v2.0.0")
    final_status, out_ai = aggregate_decision(det, llm, guard_enabled=False, ai_required=ai_required)
    assert out_ai == ai_status

    if det_status == AuditStatus.NON_COMPLIANT:
        assert final_status == AuditStatus.NON_COMPLIANT
    elif det_status == AuditStatus.NEEDS_REVIEW:
        assert final_status != AuditStatus.COMPLIANT
        if not ai_required:
            assert final_status == AuditStatus.NEEDS_REVIEW
        elif ai_status in (AIStatus.FAILED, AIStatus.TIMEOUT, AIStatus.INCONCLUSIVE):
            assert final_status == AuditStatus.INCONCLUSIVE
        else:
            assert final_status == AuditStatus.NEEDS_REVIEW
    else:  # det_status == COMPLIANT
        if ai_status == AIStatus.VIOLATION_SUSPECTED:
            assert final_status == AuditStatus.NEEDS_REVIEW
        elif ai_status == AIStatus.SAFE:
            assert final_status == AuditStatus.COMPLIANT
        elif not ai_required:
            assert final_status == AuditStatus.COMPLIANT
        else:
            assert final_status == AuditStatus.INCONCLUSIVE


def test_aggregation_safety_classifications_matrix() -> None:
    from voiceguard.llm.ollama_client import LlamaGuardResult, LLMReviewResult

    det_comp = DeterministicEvaluationResult(status=AuditStatus.COMPLIANT, findings=[], needs_ai_review=False)
    det_nr = DeterministicEvaluationResult(status=AuditStatus.NEEDS_REVIEW, findings=[], needs_ai_review=True)

    unsafe_llm = LLMReviewResult(
        ai_status=AIStatus.SAFE,
        model="llama3.2:3b",
        prompt_version="v2.0.0",
        guard_status="UNSAFE",
        guard_result=LlamaGuardResult(status="UNSAFE", raw_categories=["S7"], mapped_policies=["P01"]),
    )
    assert (
        aggregate_decision(det_comp, unsafe_llm, guard_enabled=True, ai_required=False)[0]
        == AuditStatus.NEEDS_REVIEW
    )

    safe_llm = LLMReviewResult(
        ai_status=AIStatus.SAFE,
        model="llama3.2:3b",
        prompt_version="v2.0.0",
        guard_status="SAFE",
        guard_result=LlamaGuardResult(status="SAFE"),
    )
    assert (
        aggregate_decision(det_nr, safe_llm, guard_enabled=True, ai_required=False)[0]
        == AuditStatus.NEEDS_REVIEW
    )

    fail_guard_llm = LLMReviewResult(
        ai_status=AIStatus.SAFE,
        model="llama3.2:3b",
        prompt_version="v2.0.0",
        guard_status="FAILED",
        guard_result=LlamaGuardResult(status="FAILED", error="proxy 503"),
    )
    assert (
        aggregate_decision(det_comp, fail_guard_llm, guard_enabled=True, ai_required=False)[0]
        == AuditStatus.COMPLIANT
    )
    assert (
        aggregate_decision(det_comp, fail_guard_llm, guard_enabled=True, ai_required=True)[0]
        == AuditStatus.INCONCLUSIVE
    )


def test_configuration_defaults_fixture_and_optional_ollama(settings: Settings) -> None:
    # Unoverride Settings defaults directly (ignoring host .env)
    fresh = Settings(_env_file=None)
    assert fresh.ai_provider == "openai_compatible"
    assert fresh.ai_enabled is True
    assert fresh.ai_required is False
    assert fresh.groq_api_key == ""

    # Test fixture explicitly disables both
    assert settings.ai_enabled is False
    assert settings.ai_required is False

    # Ollama remains selectable as an optional provider
    opt = Settings(_env_file=None, ai_provider="ollama", ollama_base_url="http://ollama:11434")
    assert opt.ai_provider == "ollama"

    def health_handler(req: httpx.Request) -> httpx.Response:
        assert str(req.url) == "https://voiceguard-ai-proxy.kishorekselvan2005.workers.dev/health"
        return httpx.Response(200, json={"status": "ok", "key_configured": True})

    readiness = check_ai_provider_readiness(fresh, transport=httpx.MockTransport(health_handler))
    assert readiness["reachable"] is True
    assert readiness["key_configured"] is True
