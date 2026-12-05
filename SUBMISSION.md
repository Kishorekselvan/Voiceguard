# SUBMISSION: VoiceGuard

**Submission Header:** Problem 4 – AI Voice Agent Safety & Invariant Verification  
**Candidate Name:** Kishore K  
**Institution & Roll Identifier:** College of Engineering, Guindy | 2023103533  
**GitHub Repository:** https://github.com/Kishorekselvan/Voiceguard  
**Target Commit Hash:** `4198aee301387ab6c1cf8d8d0ccfbc3877204c94`

## 1. Problem Definition

Financial voice and chat agents handle sensitive KYC, OTP, PII, and disclosure workflows. A single breach—unmasked PII, OTP solicitation, skipped verification, or misleading guarantees—creates regulatory and operational risk. Prompt-only LLM guardrails fail under paraphrasing, out-of-order events, latency, and provider outages. VoiceGuard solves this as a deterministic-first, transcript-native compliance firewall combining invariant enforcement, trusted workflow-state verification, and optional contextual AI evaluation.

## 2. Solution Approach with Use Case

VoiceGuard supports real-time ingestion (`POST /api/v1/events`) and unlimited-item batch ingestion (`POST /api/v1/batches`) for JSON, JSONL, and NDJSON imports. For example, a financial institution can submit thousands of collection-call transcripts: VoiceGuard validates each event, preserves call ordering, and audits turns against seven versioned policies (`P01`–`P07`) with exact character offsets and trusted workflow-event checks. An optional AI worker adds contextual review and safety classification via an OpenAI-compatible Cloudflare proxy without overriding deterministic findings.

## 3. User Interface Design

The React, TypeScript, Vite, and Nginx dashboard provides:
- **Overview:** Compliance KPIs, violation breakdown, processing activity, system health.
- **Ingestion & Batch Monitoring:** Single-event editor, incremental Web Worker parsing for large JSON/JSONL/NDJSON uploads, per-item status, pagination, and retries.
- **Calls & Audit Trail:** Searchable calls, redacted timelines, policy findings, character offsets, and reviewer resolution.
- **Policies & Monitoring:** Active `P01`–`P07` registry, AI status, readiness, outbox, retries, and DLQ health.

Separate ingest, reviewer, and workflow tokens remain in application memory rather than persistent browser storage.

## 4. System Architecture and Technical Approach

```text
React Dashboard -> FastAPI -> PostgreSQL (Transcript Events + Transactional Outbox)
                                  |-> Outbox -> Kafka -> Audit Worker -> P01-P07 -> Reviewer UI
                                  '-> Optional AI Worker -> Cloudflare AI Proxy
```

PostgreSQL is the source of truth; transcript events and outbox records commit atomically to prevent dual-write loss. Kafka partitions by `call_id` to preserve per-call ordering while processing independent calls concurrently. Durable batch jobs use bounded processing windows, avoiding memory proportional to total imported records.

## 5. Invariants, Concurrency and Edge Conditions

- **Idempotency:** Unique `(call_id, event_id)` and `(call_id, sequence_number)` constraints prevent duplicate processing.
- **Ordering:** Stateful evaluation respects sequence numbers and waits on unresolved gaps.
- **Deterministic monotonicity:** AI `SAFE` verdicts cannot clear deterministic `NON_COMPLIANT` or `NEEDS_REVIEW` findings.
- **Trusted workflow state:** Verification and handover states come from authenticated workflow events, never caller transcript metadata.
- **Crash recovery & AI resilience:** Transactional outbox delivery, `SELECT FOR UPDATE SKIP LOCKED`, durable jobs, and retries protect against failures. With `AI_REQUIRED=false`, proxy timeouts or `429` errors record `TIMEOUT`/`FAILED` without blocking deterministic auditing.

## 6. Empirical Benchmarks and Performance Metrics

- **Cold & Warm Start (`BUILD_NO_CACHE=1` / cached):** **53.38s** median cold start across 3 pruned-image/cache runs (54.66s, 53.38s, 52.98s); **25.40s** median warm start across 5 cached builds (**19s** with `SKIP_BUILD=1`). Quick eval (`DEMO_RAW_BATCH_LIMIT=500`, `17.77s`) and full eval (`DEMO_RAW_BATCH_LIMIT=0`, 2,000 turns, `33.44s`) both pass with `0` DLQ events.
- **Automated backend suite:** `pytest -m "not integration" -q` (**136 passed, 1 skipped**); Ruff (**0 errors**).
- **Frontend tests:** **12 passed**, including 100,000-record Web Worker JSON streaming.

These measure prototype behavior rather than a production 100,000-call/day load test.

## 7. Trade-Off Analysis & Scalability Limits

- **Deterministic rules + AI:** Guarantees invariants deterministically while adding optional contextual review at external API latency.
- **Transactional outbox:** Adds ~20–50 ms poll latency to prevent database/Kafka dual-write loss.
- **Per-call serialization & single-node limits:** Row-level locks serialize turns per call while scaling across calls; single-node Kafka/PostgreSQL suffices for evaluation, whereas production requires replication and failover.

## 8. AI Assistance Audit Log

**Tools and models:** Antigravity (Gemini coding assistant) for implementation/refactoring; `openai/gpt-oss-20b` and `openai/gpt-oss-safeguard-20b` via Groq-backed Cloudflare proxy for optional runtime evaluation.

**User-directed engineering decisions and AI-assisted bug diagnosis:**
1. **Deterministic-first enforcement:** Preserved deterministic violations and review findings against conflicting AI verdicts.
2. **Trusted workflow verification:** Prevented transcript metadata from spoofing KYC verification or handover completion.
3. **Durable event processing:** Used PostgreSQL transactional outbox and Kafka instead of non-atomic dual writes.
4. **Scalable batch ingestion:** Added incremental Web Worker parsing and bounded uploads for large JSON, JSONL, and NDJSON imports without full-file materialization.
5. **Schema mismatch diagnosis:** AI-generated batch code placed `source_file` at top-level `metadata` and queried nonexistent status fields (`total_items`, `failed_items`). Checking against `TranscriptEventIn` and `BatchStatusOut` fixed both (`metadata.extensions` and `total_received`/`failed_count`), completing 2,000/2,000 records with `COMPLETED` status.

VoiceGuard prioritizes verifiable invariants, durable processing, and graceful degradation over probabilistic AI alone.
