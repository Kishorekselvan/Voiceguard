# SUBMISSION: VoiceGuard

**Submission Header:** Problem 4 – AI Voice Agent Safety & Invariant Verification  
**Candidate Name:** Kishore K  
**Institution & Roll Identifier:** College of Engineering, Guindy | 2023103533  
**GitHub Repository:** https://github.com/Kishorekselvan/Voiceguard  
**Target Commit Hash:** `849f18434981256fca6bb0cc6521ff2f573f8d5c`

## 1. Problem Definition

Financial voice and chat agents handle sensitive operations involving KYC, OTPs, personal information, and mandatory disclosures. A single violation—such as unmasked PII, OTP solicitation, skipped verification, or misleading financial guarantees—can create significant regulatory and operational risk.

Prompt-only LLM guardrails are insufficient for continuous compliance enforcement because they can fail under paraphrasing, out-of-order events, latency, and provider outages.

VoiceGuard addresses this problem as a deterministic-first, transcript-native compliance firewall. It combines invariant-based policy enforcement, trusted workflow-state verification, and optional contextual AI evaluation to provide reliable, auditable compliance decisions.

## 2. Solution Approach with Use Case

VoiceGuard supports real-time transcript ingestion through `POST /api/v1/events` and large-scale batch ingestion through `POST /api/v1/batches`. Logical batches have no fixed item-count limit and support incremental JSON, JSONL, and NDJSON imports.

For example, a financial institution can submit thousands of collection-call transcripts for auditing. VoiceGuard validates each event, preserves call ordering, and evaluates conversations against seven versioned policies (`P01`–`P07`).

Deterministic rules identify policy violations, maintain exact character-level evidence offsets, and use trusted workflow events to verify procedural compliance. An optional AI worker performs contextual review and independent safety classification through an OpenAI-compatible Cloudflare proxy.

AI augments the deterministic engine; it never overrides established deterministic violations or unresolved review findings.

## 3. User Interface Design

The React, TypeScript, Vite, and Nginx dashboard provides:

- **Overview:** Compliance KPIs, violation distribution, processing activity, and system health.
- **Ingestion:** Single-event submission and large JSON/JSONL/NDJSON batch imports with incremental Web Worker parsing.
- **Batch Monitoring:** Per-item validation, processing status, progress, errors, pagination, and retry operations.
- **Calls & Audit Trail:** Searchable calls, redacted conversation timelines, policy findings, evidence offsets, and human-review resolution.
- **Policy Registry:** Inspection of active P01–P07 policy definitions and versions.
- **AI & System Monitoring:** AI evaluation status, service readiness, outbox activity, retries, and dead-letter queue health.

Authentication uses separate ingestion, reviewer, and workflow credentials. Role tokens remain in application memory rather than browser persistent storage.

## 4. System Architecture and Technical Approach

```text
React Dashboard
      |
   FastAPI
      |
   PostgreSQL
   |          |
Transcript   Transactional
Events       Outbox
                 |
             Kafka
                 |
          Audit Worker
                 |
        Deterministic P01–P07
                 |
           Audit Results
                 |
         Reviewer Dashboard

       Optional AI Worker
                 |
       Cloudflare AI Proxy
```

PostgreSQL is the source of truth. Transcript events and outbox records are persisted atomically, preventing dual-write loss.

Kafka partitions events by `call_id`, preserving per-call ordering while allowing independent calls to be processed concurrently. Durable batch jobs use bounded processing windows, avoiding memory usage proportional to the total number of imported records.

## 5. Invariants, Concurrency and Edge Conditions

- **Idempotency:** Unique `(call_id, event_id)` and `(call_id, sequence_number)` constraints prevent duplicate processing.
- **Ordering:** Stateful evaluation respects sequence numbers and does not incorrectly advance across unresolved gaps.
- **Deterministic monotonicity:** AI `SAFE` verdicts cannot clear deterministic `NON_COMPLIANT` or `NEEDS_REVIEW` findings.
- **Trusted workflow state:** Verification and handover states originate from authenticated workflow events, never caller-controlled transcript metadata.
- **Crash recovery:** Transactional outbox delivery, `SELECT FOR UPDATE SKIP LOCKED`, durable jobs, and retries protect against process and infrastructure failures.
- **AI resilience:** With `AI_REQUIRED=false`, proxy timeouts, rate limits, and provider failures are recorded without blocking deterministic auditing. Uncertain AI results remain distinguishable from successful evaluations.

## 6. Empirical Benchmarks and Performance Metrics

- **Cold-start and end-to-end evaluation:** 56.85 seconds with Docker cache pruned and `BUILD_NO_CACHE=1`, comprising approximately 43 seconds for build/startup and 8 seconds for evaluation.
- **Evaluation workload:** Five synthetic scenarios (10 events) plus 150 raw `INSURE-Dial` dataset turns; zero dead-letter queue events.
- **Automated backend suite:** 136 passed, 1 skipped using `pytest -m "not integration" -q`.
- **Static analysis:** Ruff reported zero errors.
- **Frontend tests:** 12 passed, including 100,000-record Web Worker streaming JSON coverage.

These results demonstrate the measured prototype behavior; they do not represent a production 100,000-call/day load test.

## 7. Trade-Off Analysis & Scalability Limits

- **Deterministic rules plus AI:** Deterministic enforcement provides predictable invariant guarantees; AI adds contextual interpretation at the cost of external latency and provider dependence.
- **Transactional outbox:** Adds approximately 20–50 ms polling latency but protects against lost events during database/Kafka dual writes.
- **Per-call serialization:** Row-level coordination intentionally serializes events within one call while allowing parallel processing across calls.
- **Single-node deployment:** Kafka replication factor 1 and one PostgreSQL instance simplify reproducible deployment but do not provide high availability. Production scaling would require replication, failover, and database resilience.

## 8. AI Assistance Audit Log

**Tools and models:** Antigravity (Gemini coding assistant) for implementation and refactoring; `openai/gpt-oss-20b` and `openai/gpt-oss-safeguard-20b` through the Groq-backed Cloudflare proxy for optional runtime evaluation.

**Important user-directed engineering decisions and AI-assisted bug diagnosis:**

1. **Deterministic-first enforcement:** Preserved deterministic violations and review findings against conflicting AI verdicts.
2. **Trusted workflow verification:** Prevented transcript metadata from spoofing KYC verification or handover completion.
3. **Durable event processing:** Used PostgreSQL transactional outbox and Kafka rather than relying on direct, non-atomic dual writes.
4. **Scalable batch ingestion:** Introduced incremental Web Worker parsing and bounded uploads to support large JSON, JSONL, and NDJSON imports without full-file materialization.
5. **Schema mismatch diagnosis:** AI-generated batch integration code placed `source_file` at the wrong metadata level and queried nonexistent status fields (`total_items`, `failed_items`). Comparing the implementation against `TranscriptEventIn` and `BatchStatusOut` exposed the mismatch. The fix moved `source_file` under `metadata.extensions` and used `total_received` and `failed_count`. The subsequent evaluation completed successfully with 150/150 records and `COMPLETED` status.

VoiceGuard prioritizes verifiable invariants, durable processing, and graceful degradation over relying exclusively on probabilistic AI decisions.
