# VoiceGuard Hybrid Architecture

VoiceGuard extends its deterministic event-driven compliance pipeline with mandatory contextual LLM evaluation (`openai/gpt-oss-20b` via Groq Cloud API), independent safety classification (`openai/gpt-oss-safeguard-20b` [Preview]), centralized policy management with Redis checksum-verified caching, durable asynchronous AI review execution (`AIReviewTask` + `voiceguard.ai-review`), and a React + Vite reviewer dashboard.

## End-to-End Event & Audit Flow

```text
Transcript / Workflow Event
  -> FastAPI Ingestion (strict role auth: API_INGEST_TOKEN / API_WORKFLOW_TOKEN)
  -> PostgreSQL: Call, TranscriptEvent / WorkflowEvent, OutboxEvent (tx outbox)
  -> Outbox Publisher: voiceguard.call-events + voiceguard.ai-review + voiceguard.audit-results
  -> Kafka Worker (Phase 1 -> Phase 2 -> Phase 3):
       1. Pinned immutable PolicyBundle (2026.12.04-v4, Redis checksum cache + DB fallback)
       2. Deterministic P01-P07 engine (Luhn, regex, P03 verification SM, P07 escalation SM)
       3. When AI is required & contextual review is needed:
          - Sync mode: ContextBuilder (PII masked + redaction map, no future turns) -> GroqAuditClient
          - Async mode (defer_ai_review=True): durable AIReviewTask (PENDING) -> voiceguard.ai-review
  -> AI Worker (src/voiceguard/messaging/ai_worker.py):
       - Phase 1: Reconstruct context up to event_id, record Call.audit_generation
       - Phase 2: Separate Bounded Semaphores (GROQ_MAX_CONCURRENCY=1, GROQ_GUARD_MAX_CONCURRENCY=1) -> openai/gpt-oss-20b + openai/gpt-oss-safeguard-20b [Preview]
       - Phase 3: Optimistic audit_generation barrier -> discard stale result as INCONCLUSIVE if mutated
  -> Risk Aggregator (aggregate_decision):
       - Critical deterministic finding cannot be overridden by LLM SAFE
       - AI_REQUIRED=true / GUARD_REQUIRED_FOR_SAFETY=true: failure, timeout, or truncation -> INCONCLUSIVE (never COMPLIANT)
       - Call completion (POST /api/v1/calls/{call_id}/complete): conversation-level CONVERSATION_COMPLETION AIReviewTask
  -> React + Vite Dashboard (frontend/) via masked paginated reviewer APIs
```

## Key Components

- **Policy Registry & Redis Cache**: `src/voiceguard/policies/registry.py`, `src/voiceguard/observability/redis_cache.py`, `policies/policies.yaml` (`bundle_version: "2026.12.04-v4"`, `P01`–`P07` at `2.0.0`, `approved_by_yubi: false`).
- **Context Builder**: `src/voiceguard/llm/context_builder.py` (`build_conversation_context`, `mask_pii_with_mapping`) ensures no future turns leak, masks PAN/OTP/email/phone, records `redacted_spans`, and tracks `truncated`.
- **Groq Cloud API Client**: `src/voiceguard/llm/groq_client.py` (`GroqAuditClient`, `check_ai_readiness`, `LLAMA_GUARD_CATEGORY_MAP`) enforces separate per-model `threading.BoundedSemaphore` concurrency, `429` `Retry-After` handling with daily-quota fast-fail, strict `LLMEvaluationPayload` Pydantic schema validation, and `EvidenceItemRef` verification (with `ollama_client.py` preserved as a compatibility alias).
- **Durable AI Queue & Worker**: `AIReviewTask` (`migrations/versions/0004_mandatory_contextual_ai.py`, revision `0004_mandatory_ai`) + `src/voiceguard/messaging/ai_worker.py` (`publish_pending_ai_review_tasks`, `process_ai_review_task`, `run_ai_worker_loop`).
- **Reviewer Dashboard**: `frontend/` (`React 18 + Vite + TypeScript`) consuming `GET /api/v1/calls`, `GET /api/v1/calls/{call_id}/audit` (masked timeline), `GET /api/v1/ai-reviews`, `GET /api/v1/monitoring/ai` (plus `/api/v1/monitoring/ollama` alias), `GET /api/v1/metrics`, and `POST /api/v1/calls/{call_id}/reviews/resolve`.
- **Benchmark Instrumentation (`benchmarks/run.py`)**: Isolates runs via `benchmark_run_id` (`call_id LIKE 'bench-<id>-%'`), separates measurement-window throughput from E2E drain duration, computes exact P50/P90/P95/P99/Max percentiles from raw observations, and samples Kafka lag + Docker container stats without holding DB locks.
