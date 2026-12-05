# Submission: VoiceGuard

**Submission Header:** Problem 4 – AI Voice Agent Safety & Invariant Verification  
**Candidate Name:** Kishore K  
**Institution & Roll Identifier:** College Of Engineering, Guindy | 2023103533  
**GitHub Repository Link:** https://github.com/Kishorekselvan/Voiceguard  
**Target Commit Hash:** `849f18434981256fca6bb0cc6521ff2f573f8d5c`  

## 1. Problem Definition

Financial voice/chat agents handle KYC, OTPs, and disclosures under strict compliance. A single breach—unmasked PII, OTP solicitation, skipped verification, or false guarantees—creates regulatory exposure. Prompt-only LLM guardrails fail under latency, phrasing variation, out-of-order streams, and provider outages. VoiceGuard is a deterministic-first, transcript-native compliance firewall guaranteeing invariant enforcement via policy rules and transactional persistence.

## 2. Solution Approach with Use Case

VoiceGuard audits live and batch transcripts through REST (`POST /api/v1/events`) and unlimited-item streaming batches (`POST /api/v1/batches`). Turns persist atomically in PostgreSQL, flow through a transactional outbox into Kafka, and are audited against `policies/policy_bundle.yaml` (`P01`–`P07`) with exact character offsets, redacted evidence, and per-call verification state. An optional AI worker routes contextual review and safety checks via an OpenAI-compatible proxy (`AI_PROVIDER=openai_compatible`), while deterministic `NON_COMPLIANT` and `NEEDS_REVIEW` findings cannot be downgraded by AI verdicts.

## 3. User Interface Design

The React + Vite + Nginx dashboard (`http://127.0.0.1:8080`, proxying `/api/*` and `/ready`) uses memory-only role tokens (`ingest`, `reviewer`, `workflow`):
- **Overview & Monitoring:** KPIs, violation breakdowns, Kafka/outbox/DLQ health, AI status.
- **Ingestion & Streaming Batch Import:** Single-event JSON editor plus a Web Worker (`@streamparser/json`) streaming `.json`, `.jsonl`, and `.ndjson` files through chunked `items:bulk` uploads without loading full files into memory.
- **Calls & Audit Trail:** Filterable calls, redacted timelines, policy badges, character offsets, and reviewer resolution (`PATCH /api/v1/violations/{id}/status`).
- **Policies, Benchmarks & Settings:** Active `P01`–`P07` inspection, latency telemetry, and RBAC role switching.

## 4. System Architecture and Technical Approach

```text
React (:8080) -> FastAPI (:8000) -> PostgreSQL (transcripts, outbox_events, batch_jobs, audit_runs, violations)
                                      |-> Outbox Publisher -> Kafka (transcript.events, transcript.events.dlq)
                                      |-> Audit Worker (per-call state + P01-P07 rules)
                                      |-> Batch Worker (unlimited-item NDJSON/JSON streaming)
                                      '-> AI Worker -> Cloudflare/Groq Proxy (optional contextual & safety check)
```

PostgreSQL is the single source of truth; transcripts and outbox rows commit atomically to prevent dual-write loss. Kafka partitions by `call_id` to preserve per-call turn ordering while scaling horizontally across calls.

## 5. Invariants, Concurrency and Edge Conditions

- **Idempotency & Ordering:** Unique `(call_id, event_id)` and `(call_id, sequence_number)` constraints deduplicate replays (`duplicate=true`); stateful evaluation waits on sequence gaps.
- **Deterministic Monotonicity:** Deterministic `NON_COMPLIANT` / `NEEDS_REVIEW` findings are never cleared by AI `SAFE` verdicts.
- **AI Resilience:** With `AI_REQUIRED=false`, proxy timeouts/`429` errors record `TIMEOUT`/`FAILED` without blocking deterministic verdicts.
- **Crash Recovery:** `SELECT FOR UPDATE SKIP LOCKED` coordinates concurrent workers; poison messages route to `transcript.events.dlq`.

## 6. Empirical Benchmarks and Performance Metrics

- **Cold boot & E2E (`BUILD_NO_CACHE=1`, pruned Docker cache):** **`56.85s`** total wall-clock (`43s` build/boot + `8s` demo eval, under the 180s limit), executing migrations, 5 synthetic scenarios (10 events), and 150 raw `datasets/raw/insure_dial` turns with `0` DLQ events.
- **Automated suite:** `pytest -m "not integration" -q` (**136 passed, 1 skipped**), `ruff check` (**0 errors**), `vitest` (**12 passed**, including 100k-record Web Worker JSON streaming).

## 7. Trade-Off Analysis & Scalability Limits

- **Transcript-first vs. embedded STT:** Removing Whisper/CT2 eliminated multi-GB image bloat and cold-boot delays; external ASR can stream directly into `/api/v1/events`.
- **PostgreSQL outbox vs. direct Kafka:** Adds ~20–50ms poll latency for zero-loss consistency.
- **10x Bottleneck:** Per-`call_id` DB row locks intentionally serialize turns within one call while scaling horizontally via Kafka partitions and read replicas.

## 8. AI Assistance Audit Log

**Tools & Models Used:** Antigravity (Gemini coding assistant) for scaffolding/refactoring; `openai/gpt-oss-20b` and `openai/gpt-oss-safeguard-20b` (via Groq proxy) for optional runtime AI review.

**Five User-Directed Decision Modifications & Bug Diagnoses:**
1. **Repo Schema Cleanup:** Initial layout contained auxiliary directories/artifacts; user enforced strict `README.md`, `SUBMISSION.md`, `Dockerfile`, `src/`, `tests/` conformance.
2. **Startup vs. Demo Separation:** `make run` initially auto-seeded synthetic calls; user separated `scripts/start_stack.sh` from `scripts/run_demo.sh`, then aligned `make run` with `scripts/run_eval.sh` for single-command evaluation.
3. **Complete STT Removal:** Rather than leaving a disabled stub, user mandated purging `src/voiceguard/stt/`, `/transcribe`, `faster-whisper`, and `AudioUploadPanel.tsx` for a transcript-first design.
4. **True Streaming JSON Parsing:** Frontend initially used `JSON.parse(await file.text())`; user required bounded-memory Web Worker streaming (`@streamparser/json`) for `.json`, `.jsonl`, and `.ndjson`.
5. **Raw Batch Schema Mismatch (AI Bug & Fix):** When adding the 150-turn `insure_dial` batch, AI placed `source_file` at top-level `metadata` and polled `total_items`/`failed_items`, causing `COMPLETED_WITH_ERRORS` and `None` counts. Diagnosis against `TranscriptEventIn` and `BatchStatusOut` moved `source_file` under `metadata.extensions` and switched to `total_received`/`failed_count`, achieving `COMPLETED` (`150/150`).
