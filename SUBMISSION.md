# VoiceGuard Technical Submission

- **Repository**: https://github.com/Kishorekselvan/Voiceguard
- **Branch / Base SHA**: `feat/voiceguard-evaluator-optimization` (from `90f6b75925ba38307686ce956cabb073d127e74a`)

## 1. Problem Definition
Autonomous voice agents handling regulated financial workflows risk exposing sensitive customer data (`P01`), soliciting OTPs/credentials (`P02`), bypassing identity verification (`P03`), making unauthorized guarantees (`P04`), coercing callers (`P05`), misrepresenting terms (`P06`), or refusing escalation (`P07`). Manual QA cannot audit 100% of calls, while naive LLM-only checks fail open on outages or hallucinate evidence. All seven policies (`P01`–`P07`, bundle `2026.12.04-v4`, `approved_by_yubi: false`) are prototype assumptions, not confirmed Yubi internal policies.

## 2. Solution Approach with Use Case
VoiceGuard provides an event-driven hybrid compliance platform for lending/collections voice agents. Every transcript turn passes deterministic rules first, escalating ambiguous turns to **Groq Cloud API** (`https://api.groq.com/openai/v1`) using `openai/gpt-oss-20b` for contextual compliance reasoning and `openai/gpt-oss-safeguard-20b` (**Preview**) for independent safety classification. One-command evaluator execution (`make run`) validates credentials, boots PostgreSQL, Kafka, API, workers, and live Groq inference, and asserts persisted outcomes.

## 3. User Interface Design
The `frontend/` React 18 + TypeScript reviewer dashboard displays pipeline health, AI queue depth, Groq provider status (`GET /api/v1/monitoring/ai`), paginated call lists, and masked turn-by-turn audit timelines (`GET /api/v1/calls/{call_id}/audit`) where card numbers, OTPs, emails, and phones are redacted while preserving exact character offsets. Reviewers resolve `NEEDS_REVIEW` findings via `POST /api/v1/calls/{call_id}/reviews/resolve`.

## 4. System Architecture and Technical Approach
- **Durable Intake & Outbox**: FastAPI (`POST /api/v1/events`) validates payloads, computes SHA-256 `payload_hash`, serializes first-time `calls` (`ON CONFLICT DO NOTHING` + `FOR UPDATE`), and atomically writes `transcript_events` and `outbox_events`. Leased `outbox_publisher.py` publishes to `apache/kafka-native:3.9.0`.
- **Three-Phase Workers**: `worker.py` and `ai_worker.py` execute deterministic `P01`–`P07` rules (`engine.py`), release DB locks, call Groq (`GroqAuditClient` with separate per-model `BoundedSemaphore`s, `429` `Retry-After` backoff, and token/latency telemetry), and commit results under a `Call.audit_generation` optimistic barrier.
- **Supply Chain & Packaging**: Multi-stage `Dockerfile` pins `python:3.14-slim` by digest, installs `requirements/runtime.lock` via `pip install --require-hashes` (no `apt-get` or Ollama/Llama weights), runs as non-root `voiceguard`, and isolates optional STT (`faster-whisper`, returning HTTP `503` when absent).

## 5. Invariants, Concurrency and Edge Conditions
- **Fail-Closed AI**: `AI_ENABLED` is the master switch; `AI_REQUIRED=true` cannot activate disabled AI. Timeouts, `401`/`429` exhaustions, invalid JSON, or truncated contexts resolve to `INCONCLUSIVE`, never `COMPLIANT`.
- **Adversarial & Evidence Guards**: `ContextBuilder` masks PII, strips prompt-injection directives, and excludes future turns. `validate_llm_result` rejects fabricated quotes or unknown policies. `run_demo.py` verifies original offsets against `redact_sensitive_text()` (e.g., `[REDACTED_CARD]`).
- **Concurrency & Ordering**: Duplicate `event_id` returns `202`; `(call_id, sequence_number)` conflicts return `409`; out-of-order turns wait/retry without advancing `last_processed_sequence`; malformed Kafka payloads route to DLQ.

## 6. Empirical Benchmarks and Performance Metrics
Measured on Windows 11 (`10.0.26300`), 16 logical CPUs, 15.69 GB RAM, Docker `29.10.1`, live Groq free-tier API (`bash scripts/run_eval.sh` / isolated Compose):
- **3 Cold Runs** (`BUILD_NO_CACHE=1`, target `<= 150s`): **`24s`**, **`21s`**, **`23s`** (all exit `0`; `Build 2–3s`, `Deps 4–6s`, `Migrations 3–5s`, `Services 7s`, `Demo 5s`; combined Groq + audit persistence on `demo-c5-e1`: `1421.9 ms`, `2064.0 ms`, `1734.3 ms`).
- **5 Warm Runs** (preserved `voiceguard:local` image & warm stack, target `<= 20s`): **`5.21s`** (fresh DB + live Groq `1626.3 ms`), **`2.39s`**, **`2.40s`**, **`2.85s`**, **`2.76s`** (idempotent `duplicate=True` reads; all exit `0`).
- **Verification**: Containerized offline `make lint` (`All checks passed!`), `make test` (`99 passed`, `1` opt-in live test skipped), `pytest tests/integration` (`4 passed`), and live Groq smoke (`10 passed`).

## 7. Trade-Off Analysis and Scalability Limits
Groq Cloud API eliminates multi-gigabyte local Ollama containers and reduces cold startup from minutes to `21s–24s` and per-turn AI latency from `~32.5s` (CPU Ollama) to `~0.7s–2.0s`. However, free-tier quotas (`openai/gpt-oss-20b`: 30 RPM / 8,000 TPM; `openai/gpt-oss-safeguard-20b`: 3 RPM / 2,000 TPM) cap sustained hybrid throughput, and single-broker Kafka (`RF=1`) / single-instance PostgreSQL remain non-HA.

## 8. AI Assistance Audit Log
Antigravity IDE coding agent assisted with refactoring, test authoring, and documentation; all behavior and timings were verified locally. Genuine defect fixed: live testing revealed `openai/gpt-oss-safeguard-20b` spent `256` `max_completion_tokens` on internal reasoning before emitting JSON `content`, returning empty output (`INCONCLUSIVE`). Increasing `groq_guard_max_completion_tokens` to `1024` resolved it (`UNSAFE`/`SAFE`, `472–812 ms`).
