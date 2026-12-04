# VoiceGuard Remediation Report

**Branch**: `fix/voiceguard-correctness`  
**Policy Bundle**: `2026.12.04-v3` (`approved_by_yubi: false`)  
**Alembic Head**: `0003_security_hardening`

---

## Part I: First-Stage Remediation Summary (Commit `61a8b94`)

- **Breaking Change (`AuditStatus`)**: Replaced `VIOLATION_FOUND` with `NON_COMPLIANT` across `AuditStatus`, `evaluator.py`, `routes.py`, `synthetic_conversations.json`, `run_demo.py`, `run_benchmark.py`, and tests; added `ViolationStatus` (`INCONCLUSIVE`, `RESOLVED_COMPLIANT`, `RESOLVED_NON_COMPLIANT`).
- **Trust Boundaries & Auth**: Rejected verification/escalation keys in transcript `metadata` (`MAX_METADATA_BYTES=4096`, `MAX_METADATA_DEPTH=4`, `MAX_METADATA_COLLECTION_LEN=25`), added `POST /api/v1/calls/{call_id}/workflow-events` and `POST /api/v1/calls/{call_id}/reviews/resolve`, and added `validate_runtime_config()` + non-root `Dockerfile` + `docker-compose.prod.yml`.
- **Detection & LLM**: Upgraded `policies.yaml` to `2026.12.04-v3` (`P01`/`P03`/`P07` v1.2.0), split `evaluator.py` into lock-free Phase 1/2/3, added `extract_contextual_window`, verbatim `evidence_quote` validation, and Llama Guard integration.
- **Messaging & Migrations**: Added `OutboxEvent.lease_token`, `AuditResultOutbox`, jittered retry backoff, `0003_security_hardening` (`JSONB`, `workflow_events`, `audit_result_outbox`, `policy_bundles`), and `validate_benchmark_thresholds()`.

---

## Part II: Second-Stage Independent Review Remediation

### Priority 1 – P03 Verification Correctness (`src/voiceguard/detection/engine.py`, `src/voiceguard/ingestion/service.py`)
- **Root Cause**: `VERIFICATION_CONFIRMED` allowed missing `verification_session_id`/`verification_generation`, permitted arbitrary session replacement via a `call_id:gen-` prefix exception, cleared `ctx.expires_at` when omitted, and `VERIFICATION_FAILED`/`VERIFICATION_EXPIRED` lacked session/generation binding.
- **Fix**: Required both `verification_session_id` and `verification_generation` for `VERIFICATION_CONFIRMED` with exact active-challenge matching, removed the synthetic-session exception, preserved/capped challenge `expires_at` (`min(ctx.expires_at, conf_exp)`), bound `VERIFICATION_FAILED`/`VERIFICATION_EXPIRED` to exact active session/generation, and rejected stale/mismatched events in both `compute_verification_context` and `ingest_workflow_event`.

### Priority 2 – P07 Workflow Timeline Correctness (`src/voiceguard/detection/engine.py`, `src/voiceguard/ingestion/service.py`)
- **Root Cause**: `ingest_workflow_event` validated handover transitions using `compute_escalation_state` bounded by the last transcript timestamp (`prior_turns[-1].timestamp`) instead of `wf_in.occurred_at`, and omitted `HANDOVER_FAILED` validation.
- **Fix**: Added `as_of: datetime | None = None` to `compute_escalation_state`, passed `as_of=wf_in.occurred_at` from `ingest_workflow_event` with full `prior_turns`, and added explicit `HANDOVER_FAILED` transition validation (`REQUESTED`/`INITIATED`/`ACCEPTED`).

### Priority 3 – Audit Concurrency (`src/voiceguard/evaluation/evaluator.py`, `src/voiceguard/ingestion/service.py`)
- **Root Cause**: `ingest_workflow_event` did not advance `Call.audit_generation`, `evaluator.py` Phase 3 skipped stale-generation rejection when `last_processed_sequence < db_event.sequence_number`, and `expire_on_commit=False` kept stale `Call` attributes in the SQLAlchemy identity map across Phase 1 → Phase 3.
- **Fix**: Incremented `call.audit_generation += 1` in `ingest_workflow_event`, added `session.expire_all()` at the start of Phase 3 in `process_transcript_event`, and wrapped Phase 1–3 in a bounded recomputation loop (`max_generation_attempts = 3`) so mid-inference workflow commits trigger clean re-evaluation from updated state.

### Priority 4 – Kafka Worker Offset Correctness (`src/voiceguard/messaging/kafka_client.py`, `src/voiceguard/messaging/worker.py`)
- **Root Cause**: When offset `N` failed with `SQLAlchemyError`, skipping `commit_message` left the consumer's local fetch position at `N+1`, allowing subsequent `N+1` commits to advance past `N`.
- **Fix**: Added `partition`/`offset` to `BrokerMessage`, implemented `seek_message` (`TopicPartition` seek in `ConfluentKafkaConsumer`, `appendleft` in `InMemoryBroker`), and tracked `blocked_partitions` in `run_worker_loop` and `drain_broker_messages` so `N+1` cannot be processed or committed after `N` fails.

### Priority 5 – Agent Transfer Authorization (`src/voiceguard/ingestion/service.py`)
- **Root Cause**: `_is_agent_authorized_for_call` checked all historical `AGENT_TRANSFER` rows, leaving previous agents permanently authorized.
- **Fix**: Replaced with `resolve_active_authorized_agent`, resolving only the latest valid `AGENT_TRANSFER` target (or initial `call.agent_id`), revoking prior agents immediately.

### Priority 6 – Production Credential Separation (`src/voiceguard/config.py`, `src/voiceguard/api/auth.py`, `src/voiceguard/api/routes.py`)
- **Root Cause**: `validate_runtime_config` did not enforce pairwise token uniqueness, `require_workflow_auth` accepted `API_REVIEWER_TOKEN`, and workflow `actor_id`/`provenance` trusted raw request-body fields.
- **Fix**: Enforced pairwise uniqueness of `API_INGEST_TOKEN`, `API_REVIEWER_TOKEN`, and `API_WORKFLOW_TOKEN` in production, restricted `require_workflow_auth` strictly to `API_WORKFLOW_TOKEN` (rejecting reviewer and ingest tokens with `403`), and bound `actor_id`/`provenance` to the authenticated role (`workflow:<actor_id>`, `authenticated:workflow`).

### Priority 7 – Review-Resolution Scope (`src/voiceguard/schemas/events.py`, `src/voiceguard/ingestion/service.py`, `src/voiceguard/api/routes.py`)
- **Root Cause**: `resolve_call_reviews` resolved all unresolved findings and audit runs on a call at once without an immutable audit action record.
- **Fix**: Added `violation_id`/`violation_ids` to `ReviewResolutionIn`, scoped updates strictly to targeted violations and their affected `AuditRun` rows, and persisted immutable `REVIEW_RESOLUTION` `WorkflowEvent` audit actions (`actor_id`, `resolved_at`, `finding_id`, `previous_state`, `new_state`, `rationale`).

### Priority 8 – Retry & Idempotency Reliability (`src/voiceguard/messaging/worker.py`, `src/voiceguard/ingestion/service.py`)
- **Root Cause**: `next_retry_at` was stored in retry payloads without enforcement, and `ingest_workflow_event` did not repeat duplicate checks after acquiring the `Call` lock or handle `IntegrityError` races.
- **Fix**: Enforced `next_retry_at` in `process_broker_message` (returning `"DEFERRED"` and re-queueing without advancing `retry_attempt` when due time has not elapsed), repeated `external_event_id` checks after acquiring the `Call` lock, and handled `IntegrityError` to return `WorkflowEventAck(duplicate=True)`.

### Priority 9 – Benchmark Acceptance Rules (`scripts/run_benchmark.py`)
- **Fix**: Extended `validate_benchmark_thresholds()` to enforce `max_kafka_lag=0`, `max_duplicate_findings=0`, and `max_processing_failures=0` alongside HTTP failure, outbox, DLQ, and audited completion constraints.

### Priority 10 – Additional Correctness Refinements
1. **Offset Preservation (`src/voiceguard/llm/ollama_client.py`)**: `build_audit_prompt` slices `extract_contextual_window` using original transcript offsets before substituting `[FILTERED_DIRECTIVE]`.
2. **Policy-Evidence Matching (`src/voiceguard/evaluation/evaluator.py`)**: `validate_llm_result` verifies `policy_id` against `policy_evidence_map` so mismatched policy/evidence pairs degrade to `INCONCLUSIVE`.
3. **Dataset Evaluation (`datasets/evaluation.py`)**: Added micro-averaged `policy_precision`, `policy_recall`, `policy_f1_score`, and `per_policy_counts` alongside binary conversation-level metrics.
4. **Log Redaction (`src/voiceguard/observability/logging.py`)**: Expanded redaction to emails (`[REDACTED_EMAIL]`), international/local phone numbers (`[REDACTED_PHONE]`), and secret-key naming suffixes (`_token`, `_secret`, `_key`, `_password`, `_passwd`, `_api_key`).
5. **Production Rate-Limiting Guard (`src/voiceguard/config.py`)**: `validate_runtime_config()` rejects production configs with rate limiting enabled unless both `REDIS_ENABLED=true` and `RATE_LIMIT_FAIL_CLOSED=true`.

---

## Unresolved / Out-of-Scope Notes
- **Demo Replay Against Pre-Existing Volume**: Re-running `docker compose run --rm demo` against the pre-existing persistent PostgreSQL volume hit `409 Conflict` on `demo-c1-wf-1` because `routes.py` now binds `actor_id`/`provenance` to authenticated role (`workflow:kyc-engine`, `authenticated:workflow`), altering `payload_hash` compared to the prior commit's seeded `demo-c1-wf-1` row. Fresh `demo` calls or unique `external_event_id`s replay idempotently.
- **Scale & Deployment**: Horizontal API/Kafka partition scaling (>1), TLS ingress termination, and Yubi compliance approval (`approved_by_yubi: false`) remain outside prototype scope.

---

## Part III: Final Targeted Security and Reliability Patch

### FIX C-01 – Reviewer Credentials Must Not Authorize Transcript Ingestion
- **Root Cause**: `require_ingest_auth` in `src/voiceguard/api/auth.py` accepted `API_REVIEWER_TOKEN` on `/api/v1/events` and `/api/v1/events/batch`.
- **Files Modified**: `src/voiceguard/api/auth.py`, `tests/integration/test_pipeline_e2e.py`, `tests/integration/test_postgres_kafka_invariants.py`, `benchmarks/locustfile.py`, `scripts/run_demo.py`, `tests/unit/test_final_security_patch.py`.
- **Implementation**: Restricted `require_ingest_auth` strictly to `API_INGEST_TOKEN`, explicitly rejecting `API_REVIEWER_TOKEN` and `API_WORKFLOW_TOKEN` with `403 Forbidden`. Updated integration tests, demo, and Locust benchmark to separate `API_INGEST_TOKEN` (ingestion) from `API_REVIEWER_TOKEN` (audit/review queries).

### FIX C-02 – Historical Reviewer-Created Workflow Events Must Not Be Trusted
- **Root Cause**: `_TRUSTED_WORKFLOW_ROLES` in `src/voiceguard/detection/engine.py` included `"reviewer"`, and `resolve_active_authorized_agent` in `src/voiceguard/ingestion/service.py` accepted `WorkflowEvent.actor_role.in_(("workflow", "reviewer"))`, allowing historical reviewer-created operational rows to affect P03, P07, or agent authorization.
- **Files Modified**: `src/voiceguard/detection/engine.py`, `src/voiceguard/ingestion/service.py`, `tests/unit/test_final_security_patch.py`.
- **Implementation**: Narrowed `_TRUSTED_WORKFLOW_ROLES = frozenset({"workflow"})`, classified non-`workflow` verification events as `UNTRUSTED_LEGACY_ROLE(<role>)`, and restricted `resolve_active_authorized_agent` to `actor_role == "workflow"` without deleting or mutating historical DB rows (`REVIEW_RESOLUTION` audit rows remain preserved). No schema migration required.

### FIX H-01 – Prevent Kafka Retry-Topic Busy Loops
- **Root Cause**: `process_broker_message` in `src/voiceguard/messaging/worker.py` immediately published failed retries and early `next_retry_at` messages back onto `kafka_topic_retry`, causing immediate re-consumption loops.
- **Files Modified**: `src/voiceguard/messaging/worker.py`, `src/voiceguard/messaging/outbox_publisher.py`, `tests/unit/test_second_stage_remediation.py`, `tests/unit/test_final_security_patch.py`.
- **Implementation**: Replaced immediate retry-topic publication with `_schedule_durable_retry`, persisting `OutboxEvent(topic=kafka_topic_retry, status="RETRY_PENDING", next_attempt_at=next_retry_at, ...)` atomically with `ProcessingFailure` prior to Kafka offset commit. `outbox_publisher.py` publishes due retries only when `next_attempt_at <= current_time`, and `drain_broker_messages` filters scheduled retry publication with `statuses=("RETRY_PENDING",)`.

### FIX H-02 – Require Explicit Finding Selection for Review Resolution
- **Root Cause**: `ReviewResolutionIn` (`src/voiceguard/schemas/events.py`) and `resolve_call_reviews` (`src/voiceguard/ingestion/service.py`) permitted omitting both `violation_id` and `violation_ids`, allowing accidental bulk approval of all pending findings on a call.
- **Files Modified**: `src/voiceguard/schemas/events.py`, `src/voiceguard/ingestion/service.py`, `tests/unit/test_security_and_hardening_regression.py`, `tests/unit/test_final_security_patch.py`.
- **Implementation**: Added `@model_validator(mode="after")` on `ReviewResolutionIn` requiring either `violation_id` or a non-empty, unique `violation_ids` list (rejecting missing, empty, duplicate, blank, or contradictory selections with HTTP `422`), and enforced strict call ownership + resolvable status (`NEEDS_REVIEW`/`INCONCLUSIVE`) checks in `resolve_call_reviews` while preserving immutable `REVIEW_RESOLUTION` audit records.

---

## Part IV: Final Two-Issue Correctness Patch

### FIX H-01 – Correct Historical Agent Ownership After Reviewer-Created Transfers
- **Root Cause**: `resolve_active_authorized_agent` in `src/voiceguard/ingestion/service.py` fell back to `Call.agent_id` when no `workflow`-role `AGENT_TRANSFER` existed, which could leave a target agent authorized if an older code version had mutated `Call.agent_id` via a `reviewer`-created `AGENT_TRANSFER`.
- **Files Modified**: `src/voiceguard/ingestion/service.py`, `tests/unit/test_final_two_issue_patch.py`.
- **Implementation**: Updated `resolve_active_authorized_agent` to check for any non-`workflow` `AGENT_TRANSFER` rows when no `workflow` `AGENT_TRANSFER` exists. If untrusted transfers exist without a subsequent authenticated `workflow` transfer, it fails closed (`None` -> `403 Forbidden`) until an explicit authenticated `workflow` transfer establishes ownership. Historical DB rows are preserved untouched; no migration was required.

### FIX H-02 – Correct Call-Level Audit Status After Reviewer Resolution
- **Root Cause**: `resolve_call_reviews` in `src/voiceguard/ingestion/service.py` recalculated `call.status` solely from `Violation.status` (overlooking `INCONCLUSIVE` / `NON_COMPLIANT` `AuditRun` records without violation rows) and queried `AuditRun.final_status` before flushing updated `AuditRun` rows under `autoflush=False`.
- **Files Modified**: `src/voiceguard/ingestion/service.py`, `tests/unit/test_final_two_issue_patch.py`.
- **Implementation**: Added `aggregate_call_status(run_statuses, violation_statuses)` enforcing deterministic precedence (`NON_COMPLIANT > NEEDS_REVIEW > INCONCLUSIVE > PENDING > COMPLIANT`), flushed updated `AuditRun.final_status` rows before re-querying, and recalculated `call.status` from both `AuditRun.final_status` and `Violation.status`.
