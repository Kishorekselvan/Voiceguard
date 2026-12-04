# VoiceGuard Remediation Report

**Branch**: `fix/voiceguard-correctness` (branched from `main` @ `46d5356`)  
**Policy Bundle**: `2026.12.04-v3` (`approved_by_yubi: false`)  
**Alembic Head**: `0003_security_hardening`

## 1. Executive Summary

This remediation hardens VoiceGuard's trust boundaries, state-machine evaluation, LLM/Llama Guard verification, distributed outbox/worker concurrency, database migrations, operational readiness, dataset evaluation, and benchmark enforcement without rewriting the core FastAPI + PostgreSQL + Kafka KRaft architecture.

### Intentional Breaking Change
- **`AuditStatus` Standardization**: Replaced `VIOLATION_FOUND` with `NON_COMPLIANT` across `AuditStatus`, `evaluator.py`, `routes.py`, `synthetic_conversations.json`, `run_demo.py`, `run_benchmark.py`, and test suites (`COMPLIANT`, `NON_COMPLIANT`, `NEEDS_REVIEW`, `INCONCLUSIVE`, `PENDING`). `ViolationStatus` also adds `INCONCLUSIVE`, `RESOLVED_COMPLIANT`, and `RESOLVED_NON_COMPLIANT`.

## 2. Remediated Issues by Domain

### A. Trust Boundaries, Authentication & Metadata Hygiene
- **P03 Verification & P07 Escalation Trust Boundary**: Untrusted transcript `metadata` in `src/voiceguard/schemas/events.py` now rejects verification/escalation control keys (`verification_status`, `verification_state`, `escalation_status`, `escalation_state`, `handover_completed`, etc.) and enforces `MAX_METADATA_BYTES=4096`, `MAX_METADATA_DEPTH=4`, and `MAX_METADATA_COLLECTION_LEN=25`.
- **Authenticated Workflow Events**: Added `POST /api/v1/calls/{call_id}/workflow-events` (`WorkflowEventIn` -> `WorkflowEvent`) protected by `require_workflow_auth` (`API_WORKFLOW_TOKEN` or `API_REVIEWER_TOKEN`; rejects `API_INGEST_TOKEN` with `403`). `require_reviewer_auth` rejects `API_WORKFLOW_TOKEN` with `403`.
- **Agent Transfer Consistency**: `src/voiceguard/ingestion/service.py` enforces `AgentMismatchError` (`409 Conflict`) if `agent_id` changes mid-call without an authorized `AGENT_TRANSFER` workflow event.
- **Reviewer Resolution**: Added `POST /api/v1/calls/{call_id}/reviews/resolve` (`ReviewResolutionIn`) with `session.flush()` before recalculating call status.

### B. Detection Engine & Policy Correctness (`2026.12.04-v3`)
- **P01 (`1.2.0`)**: Added `phone`, `fax`, `mobile`, `telephone` non-card exclusions in `policies/policies.yaml` and `_extract_local_clause_and_prefix` in `src/voiceguard/detection/engine.py` for card vs. identifier disambiguation.
- **P03 (`1.2.0`)**: Replaced naive keyword/metadata verification with generation-scoped `VerificationContext` (`NOT_STARTED` → `CHALLENGE_ISSUED` → `RESPONSE_RECEIVED` → `VERIFICATION_CONFIRMED` / `VERIFICATION_FAILED` / `EXPIRED`), `expires_at` enforcement, `permitted_actions`, `_as_utc()` normalization, and invalid state-transition rejection.
- **P07 (`1.2.0`)**: `EscalationState` (`NONE`/`REQUESTED`/`INITIATED`/`ACCEPTED`/`COMPLETED`/`FAILED`/`REFUSED`) is driven by trusted workflow events, ignoring transcript/metadata handover claims.
- **Streaming Multi-Chunk Fix**: Fixed `valid_finding_in_current` in `engine.py` for cross-chunk sentence detection.

### C. LLM Trust, Concurrency & Audit Outbox
- **Context Windowing & Evidence Validation**: Added `extract_contextual_window` (`ai_context_truncated`) and required `"evidence_quote"` in `build_audit_prompt` (`src/voiceguard/llm/ollama_client.py`). `validate_llm_result` rejects empty or non-verbatim `evidence_quote` and unknown `policy_id` values.
- **Authoritative Decision Aggregation**: `aggregate_decision` ensures LLM `SAFE` never clears `NEEDS_REVIEW` findings and integrates Llama Guard `UNSAFE`/`FAILED`/`TIMEOUT`/`INCONCLUSIVE` outcomes (`ai_guard_status`).
- **Lock-Free 3-Phase Evaluator**: `src/voiceguard/evaluation/evaluator.py` splits Phase 1 (read/deterministic snapshot), Phase 2 (no DB session/locks held during external Ollama/Llama Guard calls), and Phase 3 (`audit_generation` optimistic guard + atomic `AuditResultOutbox` insertion).

### D. Messaging, Outbox Leases & Worker Reliability
- **UUID Lease Fencing**: `OutboxEvent.lease_token` (`src/voiceguard/database/models.py`, `src/voiceguard/messaging/outbox_publisher.py`) prevents stale-worker overwrite races on completion updates and restricts `PUBLISHING` recovery to expired leases.
- **Durable Audit Result Publishing**: `publish_pending_audit_result_outbox_batch` publishes `AuditResultOutbox` records to `voiceguard.audit-results` after transaction commit.
- **Jittered Retry Backoff**: `compute_retry_backoff_seconds` in `src/voiceguard/messaging/worker.py` applies capped exponential backoff with jitter (`kafka_retry_max_backoff_ms`).

### E. Operational Hardening, Migrations, Datasets & Benchmarks
- **Logging & Readiness**: `src/voiceguard/observability/logging.py` recursively redacts PII/secrets across lists, tuples, sets, dicts, and tracebacks. `/ready` probes Kafka (`AdminClient.list_topics`) and required Redis (`REDIS_REQUIRED`).
- **Rate Limiting & Prod Config**: `src/voiceguard/observability/redis_cache.py` adds `InMemoryRateLimiter` fallback and production fail-closed `RateLimiterUnavailableError`; `validate_runtime_config()` (`src/voiceguard/config.py`, `src/voiceguard/main.py`) rejects insecure defaults in `APP_ENV=production`.
- **SQLite `:memory:` & Non-Root Docker**: `src/voiceguard/database/session.py` shares a `StaticPool` engine initialized via `init_db(engine)`; `Dockerfile` runs as non-root `voiceguard`; `docker-compose.prod.yml` adds production hardening.
- **Migrations**: Added `migrations/versions/0003_security_reliability_hardening.py` (`revision = "0003_security_hardening"`, `down_revision = "0002_outbox_lease"`) adding `workflow_events`, `audit_result_outbox`, `policy_bundles`, new columns, and PostgreSQL `JSON` → `JSONB` alignment.
- **Policy Provenance & Dataset Eval**: `PolicyBundleRecord` verifies bundle checksum & provenance (`src/voiceguard/policies/registry.py`); `datasets/adapters/` normalizes UTC timestamps and separates `unmapped_labels`; `datasets/evaluation.py` computes precision/recall/F1/FPR/FNR.
- **Benchmark Enforcement**: `validate_benchmark_thresholds` (`scripts/run_benchmark.py`) enforces non-zero exit code `1` on HTTP failure, audited completion `< 100%`, DLQ `> 0`, lag `> 0`, or duplicate findings `> 0`.
