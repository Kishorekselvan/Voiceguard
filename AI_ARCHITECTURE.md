# VoiceGuard Hybrid Architecture

VoiceGuard combines deterministic `P01`–`P07` compliance rules with best-effort contextual AI evaluation and independent safety classification routed through the hosted **Cloudflare AI Proxy** (`AI_PROVIDER=openai_compatible`, `https://voiceguard-ai-proxy.kishorekselvan2005.workers.dev/v1`), with optional local Ollama support (`AI_PROVIDER=ollama` behind `--profile ai`).

## End-to-End Event & Audit Flow

```text
Transcript / Workflow Event
  -> FastAPI Ingestion (strict role auth: API_INGEST_TOKEN / API_WORKFLOW_TOKEN)
  -> PostgreSQL: Call, TranscriptEvent / WorkflowEvent, OutboxEvent (tx outbox)
  -> Outbox Publisher: voiceguard.call-events + voiceguard.ai-review + voiceguard.audit-results
  -> Kafka Worker (Phase 1 -> Phase 2 -> Phase 3):
       1. Pinned immutable PolicyBundle (2026.12.04-v4, Redis checksum cache + DB fallback)
       2. Deterministic P01-P07 engine (Luhn, regex, P03 verification SM, P07 escalation SM)
       3. When AI_ENABLED=true & contextual review is needed:
          - Sync mode: ContextBuilder (PII masked + redaction map, no future turns) -> OllamaAuditClient
          - Async mode (defer_ai_review=True): durable AIReviewTask (PENDING) -> voiceguard.ai-review
  -> AI Client (src/voiceguard/llm/ollama_client.py):
       - openai_compatible: POST /chat/completions with public x-voiceguard-token: voiceguard-eval
         * Contextual review: response_format={"type": "json_object"}, max_tokens=256
         * Safety classification: x-voiceguard-role: guard, max_tokens=64
       - ollama (optional --profile ai): POST /api/generate
  -> Risk Aggregator (aggregate_decision(..., ai_required=settings.ai_required)):
       - Deterministic NON_COMPLIANT is never downgraded
       - Deterministic NEEDS_REVIEW is never cleared to COMPLIANT by AI SAFE
       - AI_REQUIRED=false (default): AI FAILED/TIMEOUT/INCONCLUSIVE retains deterministic status
       - AI_REQUIRED=true: AI failure/timeout/truncation -> INCONCLUSIVE (fail-closed)
  -> React + Vite Dashboard (frontend/) via masked paginated reviewer APIs
```

## Key Components

- **Policy Registry & Redis Cache**: `src/voiceguard/policies/registry.py`, `src/voiceguard/observability/redis_cache.py`, `policies/policies.yaml` (`bundle_version: "2026.12.04-v4"`, `P01`–`P07` at `2.0.0`, `approved_by_yubi: false`).
- **Context Builder**: `src/voiceguard/llm/context_builder.py` (`build_conversation_context`, `mask_pii_with_mapping`) masks PAN/OTP/email/phone, strips prompt-injection directives, and excludes future turns.
- **Provider-Aware AI Client**: `src/voiceguard/llm/ollama_client.py` (`OllamaAuditClient`, `check_ai_provider_readiness`, `LLAMA_GUARD_CATEGORY_MAP`) with `groq_client.py` preserved as a backward-compatible alias module.
- **Durable AI Queue & Worker**: `AIReviewTask` (`migrations/versions/0004_mandatory_contextual_ai.py`) + `src/voiceguard/messaging/ai_worker.py` (`commit_message` offset safety).
- **Reviewer Dashboard**: `frontend/` (`React 18 + Vite + TypeScript`) consuming `/api/v1/monitoring/ai`, `/api/v1/calls`, `/api/v1/calls/{call_id}/audit`, `/api/v1/ai-reviews`, and `/api/v1/metrics`.
