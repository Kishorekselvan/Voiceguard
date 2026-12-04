# VoiceGuard Technical Submission Summary

VoiceGuard is an event-driven compliance auditing platform evaluating autonomous voice-agent transcripts against versioned prototype safety and regulatory policies (`P01`–`P07`, bundle `2026.12.04-v3`, `approved_by_yubi: false`).

## 1. Correctness and System Invariants

VoiceGuard enforces at-least-once delivery with strict database-backed idempotency rather than claiming distributed exactly-once semantics:
- **Concurrency-Safe Transactional Outbox**: `POST /api/v1/events` computes canonical SHA-256 `payload_hash`, serializes first-time `calls` creation via PostgreSQL `INSERT ... ON CONFLICT DO NOTHING` + `SELECT ... FOR UPDATE`, and atomically commits `calls`, `transcript_events`, and `outbox_events`. Identical `event_id` retries return `202` (`duplicate=True`); conflicting payloads or mismatched `event_id` on an existing `(call_id, sequence_number)` return `409 Conflict`. `POST /api/v1/events/batch` implements independent per-item partial-success semantics.
- **Leased Outbox & Poison-Safe Worker**: `outbox_publisher.py` claims due rows with a UUID `lease_token` and 30s `PUBLISHING` lease (`locked_at`, `locked_by`), reclaims expired leases, uses jittered exponential backoff, and publishes `audit_result_outbox` atomically. `worker.py` consumes Kafka manually (`enable.auto.commit=False`), quarantines malformed JSON or missing `event_id` payloads, persists `DLQ_PUBLISH_FAILED` if DLQ fails, and skips offset commits on DB errors.
- **Trusted Workflow & Context Rule Engine**: `engine.py` separates untrusted transcript metadata (strictly bounded and rejecting verification/escalation keys) from authenticated `workflow-events` (`P03` v1.2.0 `VerificationContext` with expiry/generation scoping; `P07` v1.2.0 `EscalationState`), uses Luhn mod-10 + clause/prefix disambiguation (`P01` v1.2.0), and scopes safe-context to the matched sentence/contrast-clause.
- **Immutable Policy Snapshots & AI Trust**: `registry.py` persists `PolicyBundleRecord` checksum/provenance and rejects mutations (`PolicyImmutabilityError`). `evaluator.py` splits Phase 1/2/3 without holding DB locks across LLM calls, guards with `audit_generation`, requires verbatim `evidence_quote`, integrates Llama Guard, and never lets LLM `SAFE` clear `NEEDS_REVIEW`.

## 2. Software Engineering Rigor and Security

- **Modular Package & Authoritative Migrations**: Separated packages under `src/voiceguard/` with Alembic migrations `0001_initial_schema.py` → `0002_outbox_lease.py` → `0003_security_hardening` (PostgreSQL `JSONB`, `workflow_events`, `audit_result_outbox`, `policy_bundles`) protected by a PostgreSQL advisory lock.
- **Role-Based Auth & Hygiene**: Constant-time token auth (`auth.py`) separates `API_INGEST_TOKEN`, `API_WORKFLOW_TOKEN`, and `API_REVIEWER_TOKEN`, while `validate_runtime_config()` blocks insecure defaults in `APP_ENV=production` (`docker-compose.prod.yml` + non-root `voiceguard` user). Logs recursively redact PII, transcripts, and secrets; Docker ports bind strictly to `127.0.0.1`.
- **Verification**: `ruff check`, **49** unit/invariant tests (`AI_ENABLED=false`), **4** real PostgreSQL + Kafka KRaft integration tests (`3.76s`), and the assertion-validated Docker demo (`0.84s` clean run) all pass.

## 3. Quantitative Performance and Bottleneck Analysis

Against modelled targets (100,000 calls/day ≈ 116 events/s average; ~1,160 events/s 10× burst—illustrative assumptions only), we benchmarked the single-node Docker prototype (Windows 11, i7-1360P, 2 GB Docker VM, `AI_ENABLED=false`) across three Locust stages:
- **`stage1_smoke` (10 users, 15s)**: 59.59 RPS, 0.0% HTTP fail, API P50/P95/P99 = 30/130/300 ms, 616/616 audited (38.37 ev/s), 0 DLQ, 0 lag, worker P50 = 13.56 ms, E2E P50 = 4,811.85 ms.
- **`stage2_sustained` (30 users, 25s)**: 69.66 RPS, 0.0% HTTP fail, API P50/P95/P99 = 240/680/860 ms, 1,243/1,243 audited (47.72 ev/s), 0 DLQ, 0 lag, worker P50 = 12.89 ms, E2E P50 = 17,326.74 ms.
- **`stage3_burst` (60 users, 20s)**: 70.89 RPS, 0.0% HTTP fail, API P50/P95/P99 = 660/1,200/1,300 ms, 1,053/1,053 audited (49.32 ev/s), 0 DLQ, 0 lag, worker P50 = 12.51 ms, E2E P50 = 14,585.50 ms, 0 duplicate findings.

Diagnosing a Windows dual-stack `localhost` (`::1` → `127.0.0.1`) IPv6 fallback stall reduced host DB probe latency to ~2 ms and cut integration suite runtime from 18.5s to `3.76s`. Deterministic rule evaluation (`~12.5–13.6 ms` P50) is not the bottleneck; single-process Uvicorn intake and PostgreSQL transactional locking cap single-node throughput (~49 ev/s). Horizontal API and 3-partition worker scaling is required—and not yet measured—before claiming 100k calls/day capacity.

## 4. Key Architectural Tradeoffs

- **PostgreSQL Outbox + Kafka KRaft**: Eliminates dual-write loss/phantom events while avoiding ZooKeeper.
- **Deterministic First, Optional LLM Second**: Sub-10ms traceable offsets without hallucinated evidence; LLM failures degrade to `INCONCLUSIVE`.
- **Fail-Open Redis**: Optional optimization layer (`--profile redis`) leaving PostgreSQL as sole source of truth.
