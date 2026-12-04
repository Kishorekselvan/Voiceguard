# VoiceGuard Security Review

## 1. Authentication & Authorization Controls
- **Three-Tier Token Separation (`src/voiceguard/api/auth.py`)**:
  - `API_INGEST_TOKEN`: Authorized only for `POST /api/v1/events` and `POST /api/v1/events/batch`. Rejected (`403 Forbidden`) on workflow-event, reviewer, and admin endpoints.
  - `API_WORKFLOW_TOKEN`: Authorized for `POST /api/v1/calls/{call_id}/workflow-events`. Explicitly rejected (`403 Forbidden`) on `require_reviewer_auth` endpoints.
  - `API_REVIEWER_TOKEN`: Authorized for all reviewer/admin endpoints (`/calls/{call_id}`, `/calls/{call_id}/audit`, `/violations`, `/policies`, `/metrics`, `/reviews/resolve`, `/admin/outbox/recover`) as well as ingest and workflow endpoints.
  - All token comparisons use constant-time `hmac.compare_digest`.
- **Production Startup Guard (`validate_runtime_config` in `src/voiceguard/config.py`)**:
  - When `APP_ENV=production`, application startup fails fast if `AUTH_ENABLED=false`, any default dev token (`dev-ingest-token`, `dev-reviewer-token`, `dev-workflow-token`) is retained, tokens collide across roles, or `RATE_LIMIT_FAIL_CLOSED=false`.

## 2. Input & Trust-Boundary Hardening
- **Metadata Sanitization (`src/voiceguard/schemas/events.py`)**:
  - Rejects untrusted verification/escalation keys in transcript `metadata` (preventing caller spoofing of `P03` identity verification or `P07` escalation handover).
  - Enforces `MAX_METADATA_BYTES=4096`, `MAX_METADATA_DEPTH=4`, and `MAX_METADATA_COLLECTION_LEN=25`.
- **Agent Transfer Authorization (`src/voiceguard/ingestion/service.py`)**:
  - Mid-call `agent_id` changes require a prior authenticated `AGENT_TRANSFER` workflow event; unauthorized mismatches raise `AgentMismatchError` (`409 Conflict`).
- **AI / LLM Output Containment (`src/voiceguard/llm/ollama_client.py`, `src/voiceguard/evaluation/evaluator.py`)**:
  - Prompt injection patterns are neutralized (`build_audit_prompt`), transcripts are bounded via `extract_contextual_window` (recording `ai_context_truncated`), LLM responses require an active `policy_id` and non-empty verbatim `evidence_quote`, LLM `SAFE` never overrides `NEEDS_REVIEW` findings, and Llama Guard `UNSAFE`/`FAILED`/`TIMEOUT`/`INCONCLUSIVE` outcomes are preserved.

## 3. Data Privacy, Logging & Container Hygiene
- **Recursive Log Redaction (`src/voiceguard/observability/logging.py`)**:
  - `redact_sensitive_value` recursively masks sensitive keys (`text`, `transcript`, `authorization`, `x-api-key`, `api_key`, `token`, `secret`, `password`, etc.) and regex PII patterns (card numbers, PAN, Aadhaar, OTP) across nested dicts, lists, tuples, sets, and formatted tracebacks.
- **Container & Network Hardening**:
  - `Dockerfile` creates and switches to non-root user `voiceguard`.
  - `docker-compose.yml` binds exposed host ports strictly to `127.0.0.1` (`5432`, `9092`, `8000`, `6379`).
  - `docker-compose.prod.yml` enforces `APP_ENV=production`, `REDIS_REQUIRED=true`, `RATE_LIMIT_FAIL_CLOSED=true`, and requires explicit non-default credentials/tokens.

## 4. Remaining Security Assumptions / Non-Goals
- Transport TLS termination, external KMS/secret manager integration, and OIDC/JWT rotation are left to the deployment ingress/platform layer.
- Prototype policies (`P01`–`P07`) carry `approved_by_yubi: false` and require compliance sign-off prior to production use.
