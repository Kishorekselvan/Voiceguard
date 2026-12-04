# VoiceGuard Technical Submission Summary

VoiceGuard is an event-driven compliance auditing platform evaluating autonomous voice-agent transcripts against versioned prototype safety and regulatory policies (`P01`–`P07`, bundle `2026.12.04-v2`, `approved_by_yubi: false`).

## 1. Correctness and System Invariants

VoiceGuard enforces at-least-once delivery with strict database-backed idempotency rather than claiming distributed exactly-once semantics:
- **Concurrency-Safe Transactional Outbox**: `POST /api/v1/events` computes canonical SHA-256 `payload_hash`, serializes first-time `calls` creation via PostgreSQL `INSERT ... ON CONFLICT DO NOTHING` + `SELECT ... FOR UPDATE`, and atomically commits `calls`, `transcript_events`, and `outbox_events`. Identical `event_id` retries return `202` (`duplicate=True`); conflicting payloads or mismatched `event_id` on an existing `(call_id, sequence_number)` return `409 Conflict`. `POST /api/v1/events/batch` implements independent per-item partial-success semantics.
- **Leased Outbox & Poison-Safe Worker**: `outbox_publisher.py` claims due rows with a 30s `PUBLISHING` lease (`locked_at`, `locked_by`), reclaims stale leases, marks exhausted broker outages `RECOVERABLE_FAILURE`, and supports recovery via `--recover` or `/api/v1/admin/outbox/recover`. `worker.py` consumes Kafka manually (`enable.auto.commit=False`), quarantines malformed JSON or missing `event_id` payloads without crashing, persists `DLQ_PUBLISH_FAILED` if DLQ publishing fails, and skips offset commits on DB errors.
- **Context & State-Machine Rule Engine**: `engine.py` replaces keyword matching with `VerificationState` (`NOT_STARTED` → `CHALLENGE_ISSUED` → `RESPONSE_RECEIVED` → `VERIFICATION_CONFIRMED`/`VERIFICATION_FAILED`, `P03` v1.1.0), sequence-aware `EscalationState` resetting on each customer request (`P07` v1.1.0), Luhn mod-10 + card-context checks excluding order/tracking IDs (`P01` v1.1.0), and sentence/contrast-clause safe-context scoping.
- **Immutable Policy Snapshots & AI Trust**: `registry.py` rejects mutated content on existing versions (`PolicyImmutabilityError`) and fails safe (`INCONCLUSIVE`) if historical snapshots are deleted. Optional Ollama evaluation (`evaluator.py`) rejects unknown `policy_id` or fabricated `evidence_quote` outputs as `INCONCLUSIVE` and never promotes `NEEDS_REVIEW` to `CONFIRMED`.

## 2. Software Engineering Rigor and Security

- **Modular Package & Authoritative Migrations**: Separated packages under `src/voiceguard/` with Alembic migrations `0001_initial_schema.py` → `0002_outbox_lease.py` protected by a PostgreSQL advisory lock.
- **Role-Based Auth & Hygiene**: Constant-time token auth (`auth.py`) protects ingestion (`API_INGEST_TOKEN`) and sensitive reviewer/admin routes (`API_REVIEWER_TOKEN`), while `/health` and `/ready` stay public. Logs redact card/PAN/Aadhaar/OTP patterns, transcripts, and auth tokens; Docker ports bind strictly to `127.0.0.1`.
- **Verification**: `ruff check`, **42** unit/invariant tests (plus `AI_ENABLED=false`), **4** real PostgreSQL + Kafka KRaft integration tests (pass back-to-back), and the assertion-validated Docker demo (`23.35s` clean stack run) all pass.

## 3. Quantitative Performance and Bottleneck Analysis

Against modelled targets (100,000 calls/day ≈ 116 events/s average; ~1,160 events/s 10× burst—illustrative assumptions only), we benchmarked the single-node Docker prototype (Windows 11, i7-1360P, 2 GB Docker VM, `AI_ENABLED=false`) across three Locust stages:
- **`stage1_smoke` (10 users, 15s)**: 56.24 RPS, 0.0% HTTP fail, API P50/P95/P99 = 33/170/280 ms, 569/569 audited (35.00 ev/s), 0 DLQ, 0 lag, worker P50 = 8.48 ms, E2E P50 = 282.83 ms.
- **`stage2_sustained` (30 users, 25s)**: 61.00 RPS, 0.0% HTTP fail, API P50/P95/P99 = 290/780/980 ms, 1,127/1,127 audited (42.64 ev/s), 0 DLQ, 0 lag, worker P50 = 8.77 ms, E2E P50 = 6,278.79 ms.
- **`stage3_burst` (60 users, 20s)**: 64.43 RPS, 0.0% HTTP fail, API P50/P95/P99 = 740/1,400/1,600 ms, 1,033/1,033 audited (48.04 ev/s), 0 DLQ, 0 lag, worker P50 = 8.00 ms, E2E P50 = 5,624.48 ms, 0 duplicate findings.

Diagnosing a Windows dual-stack `localhost` (`::1` → `127.0.0.1`) IPv6 fallback stall reduced host DB probe latency to ~2 ms and cut integration suite runtime from 18.5s to ~5–6s. Deterministic rule evaluation (`~8 ms` P50) is not the bottleneck; single-process Uvicorn intake and PostgreSQL transactional locking cap single-node throughput (~48 ev/s). Horizontal API and 3-partition worker scaling is required—and not yet measured—before claiming 100k calls/day capacity.

## 4. Key Architectural Tradeoffs

- **PostgreSQL Outbox + Kafka KRaft**: Eliminates dual-write loss/phantom events while avoiding ZooKeeper.
- **Deterministic First, Optional LLM Second**: Sub-10ms traceable offsets without hallucinated evidence; LLM failures degrade to `INCONCLUSIVE`.
- **Fail-Open Redis**: Optional optimization layer (`--profile redis`) leaving PostgreSQL as sole source of truth.
