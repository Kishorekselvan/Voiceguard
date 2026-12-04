# VoiceGuard Technical Submission Summary

VoiceGuard is an event-driven compliance auditing platform designed to continuously evaluate autonomous voice-agent transcripts against versioned safety and regulatory policies (`P01`–`P07`, prototype assumptions with `approved_by_yubi: false`).

## 1. Correctness and System Invariants (35%)

VoiceGuard enforces at-least-once delivery with strict database-backed idempotency rather than claiming distributed exactly-once semantics:
- **Transactional Outbox**: `POST /api/v1/events` validates incoming `TranscriptEventIn` payloads, computes a canonical SHA-256 `payload_hash`, and persists `calls`, `transcript_events`, and `outbox_events` in one PostgreSQL transaction. Duplicate `event_id` deliveries with identical hashes return `duplicate=True`; conflicting payloads raise `409 Conflict`.
- **Per-Call Ordering & Concurrency Safety**: Kafka messages are keyed by `call_id`, pinning all turns of a call to one partition. The audit worker locks the `calls` row (`SELECT ... FOR UPDATE`), validates `sequence_number == last_processed_sequence + 1`, and routes premature events (`OutOfOrderEventError`) to `voiceguard.call-events-retry` before committing offsets.
- **Immutable Evidence & Policy Pinning**: Every `calls` record pins `active_policy_version` on its first audit so mid-call policy updates never silently mutate an active audit. Confirmed violations store exact `evidence_text` and character offsets `[start_offset:end_offset]` matching the persisted transcript. Unique constraints on `(event_id, policy_bundle_version)` and `(call_id, event_id, policy_id, rule_id, start_offset, end_offset)` make retries and worker replays idempotent.
- **Fail-Safe AI Boundaries**: Optional Ollama evaluation (`AI_ENABLED`) is never invoked on clean turns, cannot override confirmed deterministic violations, and maps timeouts or malformed JSON to `INCONCLUSIVE`—never `COMPLIANT`. All 12 mandatory invariants pass automated verification (`tests/invariants/test_system_invariants.py`).

## 2. Software Engineering Rigor and Maintainability (25%)

- **Modular Package Layout**: Clean separation across `api`, `schemas`, `ingestion`, `messaging`, `policies`, `detection`, `llm`, `evaluation`, `database`, and `observability` under `src/voiceguard/`.
- **Context-Aware Rule Engine**: `policies/policies.yaml` is validated at startup via Pydantic (checking regex syntax, duplicate policy/rule IDs, and provenance). The engine distinguishes agent vs. customer speech, safe warnings ("never share your OTP"), quoted speech, hypotheticals, multi-chunk split sentences, and conversation-level KYC/escalation history (`P03`, `P07`).
- **Observability & Hygiene**: Structured JSON logs automatically redact card numbers, PAN/Aadhaar patterns, and transcript text (`redact_sensitive_text`). All 35 unit/invariant tests, 1 live Docker integration test, and `ruff check` pass with zero errors.

## 3. Performance Optimization and Quantitative Depth (20%)

Using illustrative operational assumptions (100,000 calls/day ≈ 116 events/s average, 1,160 events/s 10× burst), we benchmarked the single-node Docker prototype (i7-1360P, 2 GB Docker Linux VM, `AI_ENABLED=false`) across three Locust stages:
- **Stage 1 (10 users, 15s)**: 62.14 HTTP RPS, 0.0% failures, API P50/P95/P99 = 28/99/130 ms, 645 unique events processed (39.37 ev/s), worker P50 = 6.06 ms, E2E P50 = 296.08 ms.
- **Stage 2 (30 users, 20s)**: 75.33 HTTP RPS, 0.0% failures, API P50/P95 = 260/430 ms, 1,074 unique events (49.76 ev/s), E2E P50 = 1,908.86 ms.
- **Stage 3 (60 users, 20s)**: 76.30 HTTP RPS, 0.0% failures, API P50/P95/P99 = 620/970/1,200 ms, 1,158 unique events (53.53 ev/s), 80 duplicates suppressed, 0 DLQ, 0 Kafka lag after drain, **100.0% terminal completion**.

**Optimization & Bottleneck Analysis**: During initial profiling, per-message `producer.flush()` in the outbox publisher created unnecessary round-trips; replacing it with batch `publish_many` reduced single-batch broker overhead. The remaining single-node ceiling (~76 RPS / 54 ev/s) is bounded by single-process Uvicorn intake and PostgreSQL transaction latency rather than deterministic rule evaluation (~6.1 ms P50). We explicitly do **not** claim verified 100k calls/day capacity on a single laptop node; horizontal scaling across multiple API workers and 3 partition-aligned Kafka workers is the clear scaling path.

## 4. Technical Defense and Architectural Mastery (20%)

Key defensible design decisions:
- **Why PostgreSQL Outbox + Kafka KRaft?** Dual-writing API → DB + Kafka risks lost events or phantom messages on crash; the transactional outbox guarantees durable intake before asynchronous Kafka fan-out, while KRaft removes ZooKeeper complexity.
- **Why Deterministic First, Optional LLM Second?** Regex/contextual rules give sub-10ms deterministic latency, exact character offsets, and zero hallucinated evidence; Ollama is reserved strictly for ambiguous `NEEDS_REVIEW` turns.
- **Why Fail-Open Redis?** Redis accelerates policy reads and rate limiting when enabled (`--profile redis`), while PostgreSQL remains the authoritative source of truth so Redis outages never compromise audit correctness.
