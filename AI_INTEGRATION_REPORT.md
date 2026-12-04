# VoiceGuard AI Integration Report

## Implemented Integrations

1. **Mandatory Contextual Reasoning (`GroqAuditClient.evaluate_context`)**:
   - Configured via `AI_PROVIDER=groq`, `AI_REQUIRED=true`, `AI_ENABLED=true`, `GROQ_CONTEXT_MODEL=openai/gpt-oss-20b`, `AI_PROMPT_VERSION=v2.0.0`, `GROQ_MAX_CONCURRENCY=1`.
   - Consumes `BuiltConversationContext` (masked prior turns up to `current_turn`, never future turns, with `redacted_spans` and `context_digest`).
   - Validates structured JSON output against `LLMEvaluationPayload` (`SAFE | VIOLATION | NEEDS_REVIEW`, `confidence`, `policy_id`, `evidence_quote`, `evidence_items`, `contextual_signals`, `rationale`).
   - Verifies evidence quotes against either raw transcript text or the context `redacted_spans` mapping; fabricated quotes or unknown policy IDs downgrade to `INCONCLUSIVE` / `NEEDS_REVIEW`.
   - Note: `openai/gpt-oss-20b` is not behaviourally identical to `llama3.2:3b`.
2. **Independent Safety Classifier (`GroqAuditClient.classify_safety`)**:
   - Configured via `GROQ_GUARD_MODEL=openai/gpt-oss-safeguard-20b` (**Preview** model), `GROQ_GUARD_ENABLED=true`, `GUARD_REQUIRED_FOR_SAFETY=true`, `GROQ_GUARD_MAX_CONCURRENCY=1`.
   - Parses structured JSON (`status`, `category`, `evidence`, `rationale`, `human_review_required`) with plain-text fallback, mapping safety categories (`S1`, `S2`, `S5`, `S7`, `S10`, `S11`, `S12`, `S13`) via `LLAMA_GUARD_CATEGORY_MAP` to VoiceGuard policies (`P05`, `P01`, `P06`).
   - Stored separately in `AIReviewTask.safety_classification` and `AuditRun.ai_guard_status`.
3. **Rate-Limit, Auth & Monitoring Controls**:
   - `429` responses honor `Retry-After` headers with bounded exponential backoff, and daily quota (`TPD`/`RPD`) or `401`/`403` errors fail closed immediately without burning retries or exposing `GROQ_API_KEY`.
   - `GET /api/v1/monitoring/ai` (with `/api/v1/monitoring/ollama` compatibility alias) exposes provider readiness, model availability, Preview status, and AI task queue metrics without exposing secrets.
4. **Verification Status**:
   - Unit, invariant, and failure-mode tests (using `httpx.MockTransport` for `401`, `429` + `Retry-After`, daily quota, timeout, malformed JSON, and missing `GROQ_API_KEY`) verify fail-closed behavior and contracts.
   - Live Groq Cloud API calls require `GROQ_API_KEY` to be configured in `.env`.
