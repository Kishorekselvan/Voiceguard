# Submission: VoiceGuard

**Submission Header:** Problem 4 – AI Voice Agent Safety & Invariant Verification  
**Candidate Name:** Kishore K  
**Institution & Roll Identifier:** College Of Engineering, Guindy | 2023103533  
**GitHub Repository Link:** https://github.com/Kishorekselvan/Voiceguard  
**Target Commit Hash:** `849f18434981256fca6bb0cc6521ff2f573f8d5c`  

## 1. Problem Definition

Financial-services voice and chat agents execute sensitive workflows—KYC verification, OTP authentication, card issuance, and loan disclosures—under strict regulatory compliance. Even a single policy breach (leaking an unmasked PAN/Aadhaar, requesting an OTP or PIN, bypassing identity verification before disclosing account balances, or offering false financial guarantees) creates immediate legal and reputational exposure. Purely prompt-based LLM guardrails fail under latency, phrasing variation, out-of-order streaming transcripts, and provider outages. VoiceGuard solves this as a deterministic-first, transcript-native compliance auditing platform where invariant enforcement is guaranteed by policy logic and transactional persistence rather than probabilistic AI availability.

## 2. Solution Approach with Use Case

VoiceGuard acts as an automated compliance firewall for live and batch customer-agent transcripts. In a banking/insurance support workflow, every agent or customer turn is ingested via REST (`POST /api/v1/events`) or unlimited-item streaming batches (`POST /api/v1/batches`), stored durably in PostgreSQL, and published via a transactional outbox to Kafka. Deterministic rule evaluators audit each turn against a versioned policy bundle (`policies/policy_bundle.yaml`, policies `P01`–`P07`) with exact character offsets, redacted evidence, and stateful verification tracking. When enabled, a secondary AI worker routes contextual review and safety classification through an OpenAI-compatible proxy (`AI_PROVIDER=openai_compatible`), while deterministic `NON_COMPLIANT` and `NEEDS_REVIEW` findings can never be downgraded by AI verdicts.

## 3. User Interface Design

VoiceGuard ships an enterprise React + Vite + Nginx dashboard (`http://127.0.0.1:8080`, proxying `/api/*` and `/ready` to FastAPI) with memory-only role tokens (`ingest`, `reviewer`, `workflow`):
- **Overview & Monitoring:** Live KPI counters, violation breakdowns, Kafka/outbox/DLQ health, and AI provider status.
- **Ingestion & Streaming Batch Import:** Single-event JSON editor plus a Web Worker (`@streamparser/json`) streaming `.json`, `.jsonl`, and `.ndjson` files incrementally through durable chunked uploads (`items:bulk`) without loading large files into browser memory.
- **Calls & Audit Trail:** Filterable call list, turn-by-turn redacted transcript timeline, policy rule hit badges, character offsets, and human reviewer resolution workflow (`PATCH /api/v1/violations/{id}/status`).
- **Policies, Benchmarks & Settings:** Active `P01`–`P07` rule inspection, latency/throughput telemetry, and runtime RBAC role switching.

## 4. System Architecture and Technical Approach

```text
React Dashboard (:8080) -> FastAPI (:8000) -> PostgreSQL (transcripts, outbox_events, batch_jobs, audit_runs, violations)
                                                |-> Outbox Publisher -> Kafka (transcript.events, transcript.events.dlq)
                                                |-> Audit Worker (per-call state + P01-P07 rules)
                                                |-> Batch Worker (unlimited-item NDJSON/JSON streaming)
                                                '-> AI Worker -> Cloudflare/Groq Proxy (optional contextual & safety check)
```

PostgreSQL is the single source of truth. Transcripts and outbox rows commit atomically, eliminating dual-write loss. Kafka partitions by `call_id` so turns for a given call are processed in strict order while different calls scale horizontally. Redacted structured logging ensures raw PII never reaches logs or AI payloads unmasked.

## 5. Invariants, Concurrency and Edge Conditions

- **Out-of-order & duplicate delivery:** Unique `(call_id, event_id)` and `(call_id, sequence_number)` constraints enforce idempotent ingestion (`duplicate=true` on replays); per-call stateful ordering waits cleanly for missing sequence gaps.
- **Deterministic monotonicity:** Deterministic `NON_COMPLIANT` findings are never downgraded, and deterministic `NEEDS_REVIEW` findings are never cleared to `COMPLIANT` by an AI `SAFE` verdict.
- **AI outage / rate-limit resilience:** With `AI_REQUIRED=false` (default), proxy timeouts or `429` responses record `TIMEOUT`/`FAILED` on `audit_runs` while preserving deterministic verdicts.
- **Crash recovery & DLQ:** Poison payloads after bounded retries move to `transcript.events.dlq`; `SELECT FOR UPDATE SKIP LOCKED` claims outbox and batch rows safely across concurrent workers.

## 6. Empirical Benchmarks and Performance Metrics

- **Cold boot & E2E (`BUILD_NO_CACHE=1`, pruned Docker cache):** **45s** total (`make run` / `scripts/run_eval.sh`, well under the 180s limit), executing migrations, stack startup, 5 deterministic synthetic scenarios (10 events), and a 150-turn raw batch sample from `datasets/raw/insure_dial` with `0` DLQ events.
- **Automated suite:** `pytest -m "not integration" -q` (**136 passed, 1 skipped**), `ruff check` (**0 errors**), and `vitest` (**12 passed**, including streaming parse of 100,000-record JSON arrays in a Web Worker).

## 7. Trade-Off Analysis & Scalability Limits

- **Transcript-first vs. in-process STT:** Removing embedded Whisper/CT2 STT eliminated multi-GB model downloads and cold-boot delays; external ASR services can still stream transcripts directly into `/api/v1/events`.
- **PostgreSQL outbox vs. direct Kafka produce:** Outbox adds one DB write + poll hop (~20–50ms) in exchange for zero-loss transactional consistency and deterministic crash recovery.
- **Scaling bottleneck:** Single-table PostgreSQL row locks per `call_id` serialize turns within one call (intentional for invariant ordering) while scaling horizontally across distinct calls via Kafka partitions.

## 8. AI Assistance Audit Log

AI coding assistance was used to scaffold Docker Compose service wiring, Alembic migrations, frontend React/Web Worker components, and pytest/Vitest test cases. All policy invariants (`P01`–`P07`), transactional outbox semantics, batch ingestion state transitions, and deterministic demo/E2E assertions were verified by executing the live containerized test suite and end-to-end Docker stack.
