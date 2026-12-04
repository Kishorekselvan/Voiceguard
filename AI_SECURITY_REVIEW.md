# VoiceGuard AI Security Review

## Security Controls Implemented & Verified

1. **Fail-Closed Mandatory AI & Guard Semantics**:
   - With `AI_REQUIRED=true` and `GUARD_REQUIRED_FOR_SAFETY=true`, any Ollama outage, timeout, malformed JSON, truncated context (without deterministic `NON_COMPLIANT`), or unavailable Llama Guard check resolves to `INCONCLUSIVE` / `NEEDS_REVIEW`, never `COMPLIANT`.
2. **Prompt Injection & Untrusted Transcript Isolation**:
   - `build_conversation_context` and `build_audit_prompt` wrap transcript content in `<transcript_data>` delimiters, instruct the model to treat it strictly as untrusted data, and filter directive patterns (`[FILTERED_DIRECTIVE]`).
   - `validate_llm_result` enforces strict `LLMEvaluationPayload` schema validation, rejects unknown `policy_id` values outside the pinned `PolicyBundle`, and verifies evidence quotes against raw text or context `redacted_spans`.
   - LLM verdicts cannot confirm violations (`ViolationStatus.NEEDS_REVIEW` only) and cannot override deterministic `CRITICAL` violations.
3. **PII Redaction Before Inference & Dashboard Display**:
   - `mask_pii_with_mapping` masks card numbers, OTPs, emails, and phones before building prompts.
   - `GET /api/v1/calls/{call_id}/audit` exposes `timeline` with `masked_text` (via `redact_sensitive_text`) so raw PAN/OTP values are not leaked to dashboard views.
4. **Role & Credential Separation**:
   - `POST /api/v1/events` and `/events/batch` accept `API_INGEST_TOKEN` only.
   - `POST /api/v1/calls/{call_id}/complete` requires `API_WORKFLOW_TOKEN` or `API_REVIEWER_TOKEN` (`API_INGEST_TOKEN` returns `403`).
   - `GET /api/v1/calls`, `GET /api/v1/ai-reviews`, `GET /api/v1/monitoring/ollama`, and `POST /api/v1/calls/{call_id}/reviews/resolve` require `API_REVIEWER_TOKEN`.
5. **Policy Bundle Integrity & Redis Cache Verification**:
   - `RedisCacheClient.get_policy_bundle` verifies `bundle_checksum` against PostgreSQL's `PolicyBundleRecord` and automatically evicts tampered/mismatched cache entries before falling back to PostgreSQL.
6. **Optimistic Concurrency (`audit_generation`)**:
   - `process_ai_review_task` claims `Call.audit_generation` in Phase 1, runs Ollama inference outside DB locks in Phase 2, and rejects stale results as `INCONCLUSIVE` in Phase 3 if `Call.audit_generation` changed mid-inference.
