# VoiceGuard Security Review

## 1. Authentication & Credential Separation (`src/voiceguard/api/auth.py`, `src/voiceguard/config.py`)
- **Strict Three-Role Token Separation**:
  - `API_INGEST_TOKEN`: Exclusively authorized for `POST /api/v1/events` and `POST /api/v1/events/batch` (`require_ingest_auth` rejects both `API_REVIEWER_TOKEN` and `API_WORKFLOW_TOKEN` with `403 Forbidden`).
  - `API_WORKFLOW_TOKEN`: Exclusively authorized for `POST /api/v1/calls/{call_id}/workflow-events` (`require_workflow_auth` rejects both `API_INGEST_TOKEN` and `API_REVIEWER_TOKEN` with `403 Forbidden`).
  - `API_REVIEWER_TOKEN`: Authorized exclusively for reviewer/admin endpoints (`/calls/*`, `/violations`, `/policies`, `/metrics`, `/reviews/resolve`, `/admin/outbox/recover`) and requires explicit `violation_id` or `violation_ids` selection for review resolution.
  - Workflow `actor_id` and `provenance` are bound server-side to the authenticated role (`workflow:<actor_id>`, `authenticated:workflow`), and historical non-`workflow` (`reviewer`) workflow records are classified as untrusted (`UNTRUSTED_LEGACY_ROLE`) for P03, P07, and agent transfers.
- **Production Startup Guard (`validate_runtime_config`)**:
  - Enforces `AUTH_ENABLED=true`, non-placeholder tokens (>= 16 chars), **pairwise uniqueness** across `API_INGEST_TOKEN`, `API_REVIEWER_TOKEN`, and `API_WORKFLOW_TOKEN`, non-default DB credentials, and `REDIS_ENABLED=true` + `RATE_LIMIT_FAIL_CLOSED=true` when rate limiting is enabled.

## 2. Trust-Boundary & State-Machine Containment
- **P03 & P07 Trust Boundaries**: Untrusted transcript `metadata` rejects verification/escalation keys; `VERIFICATION_CONFIRMED`, `VERIFICATION_FAILED`, and `VERIFICATION_EXPIRED` require exact active `verification_session_id` and `verification_generation` matching without synthetic-session exceptions or silent expiry clearing/extension.
- **Agent Transfer Revocation & Historical Fail-Closed Ownership**: `resolve_active_authorized_agent` authorizes only the latest valid `workflow` `AGENT_TRANSFER` target, revoking prior agents immediately, and fails closed (`None` → `403 Forbidden`) when untrusted historical transfers exist without a superseding `workflow` transfer.
- **AI / LLM Containment**: `build_audit_prompt` slices windows using original offsets before sanitizing injection markers; `validate_llm_result` validates `policy_id` against `policy_evidence_map` and requires verbatim `evidence_quote`.

## 3. Data Privacy, Logging & Container Hygiene
- **Recursive Log Redaction (`src/voiceguard/observability/logging.py`)**: Redacts cards, PAN, Aadhaar, emails, phone numbers, OTP/PIN/CVV/Bearer tokens, and secret-key naming variations (`_token`, `_secret`, `_key`, `_password`, `_passwd`, `_api_key`) across nested containers and tracebacks.
- **Container & Network**: Non-root `voiceguard` user in `Dockerfile`, `127.0.0.1` port bindings in `docker-compose.yml`, hardened `docker-compose.prod.yml`.
