Branch: feat/voiceguard-evaluator-optimization
Commit: 4e72d4e643ae48f4af73fdef847a5098996ceb71
AI Mode: Hosted Cloudflare AI Proxy (AI_PROVIDER=openai_compatible, AI_REQUIRED=false; optional local Ollama under profile ai)
Tests: 136 passed, 1 skipped (unit+invariants offline) | Cold Run: 21s (proxy up), 19s (proxy unreachable)

# VoiceGuard Technical Submission

- **Repository**: https://github.com/Kishorekselvan/Voiceguard
- **Branch / Base SHA**: `feat/voiceguard-evaluator-optimization` (code commit `4e72d4e643ae48f4af73fdef847a5098996ceb71`)

## 1. Problem Definition
Autonomous voice agents handling regulated financial workflows risk exposing sensitive customer data (`P01`), soliciting OTPs/credentials (`P02`), bypassing identity verification (`P03`), making unauthorized guarantees (`P04`), coercing callers (`P05`), misrepresenting terms (`P06`), or refusing escalation (`P07`). Manual QA cannot audit 100% of calls, while naive LLM-only checks fail open on outages or hallucinate evidence. All seven policies (`P01`–`P07`, bundle `2026.12.04-v4`, `approved_by_yubi: false`) are prototype assumptions, not confirmed Yubi internal policies.

## 2. Solution Approach with Use Case
VoiceGuard provides an event-driven hybrid compliance platform for lending/collections voice agents. Every transcript turn passes deterministic rules first, escalating ambiguous turns to the **hosted Cloudflare AI proxy** (`https://voiceguard-ai-proxy.kishorekselvan2005.workers.dev/v1`, `AI_PROVIDER=openai_compatible`, `AI_ENABLED=true`, `AI_REQUIRED=false`) using public header `x-voiceguard-token: voiceguard-eval`. The proxy holds the Groq API key exclusively in Worker secrets and routes contextual JSON review and safety classification (`x-voiceguard-role: guard`) internally—so evaluators run `make run` / `bash scripts/run_eval.sh` with zero private AI credentials. Optional local Ollama (`AI_PROVIDER=ollama`) remains behind Docker Compose `profiles: ["ai"]` (`ollama`, `ollama-init`).

## 3. User Interface Design
The `frontend/` React 18 + TypeScript reviewer dashboard displays pipeline health, AI queue depth, provider readiness (`GET /api/v1/monitoring/ai` checks proxy `/health` with a 3s timeout without failing overall `/ready` when `AI_REQUIRED=false`), paginated call lists, and masked turn-by-turn audit timelines (`GET /api/v1/calls/{call_id}/audit`) where card numbers, OTPs, emails, and phones are redacted while preserving exact character offsets. Reviewers resolve `NEEDS_REVIEW` findings via `POST /api/v1/calls/{call_id}/reviews/resolve`.

## 4. System Architecture and Technical Approach
- **Durable Intake & Outbox**: FastAPI (`POST /api/v1/events`) validates payloads, computes SHA-256 `payload_hash`, serializes first-time `calls` (`ON CONFLICT DO NOTHING` + `FOR UPDATE`), and atomically writes `transcript_events` and `outbox_events`. Leased `outbox_publisher.py` publishes to `apache/kafka-native:3.9.0`.
- **Three-Phase Workers**: `worker.py` and `ai_worker.py` execute deterministic `P01`–`P07` rules (`engine.py`), release DB locks, call the configured AI provider (`openai_compatible` or `ollama` in `ollama_client.py` with `httpx.MockTransport` testability, `AI_TIMEOUT_SECONDS=10`, `AI_MAX_RETRIES=0`), commit results under `Call.audit_generation`, and commit Kafka offsets via `consumer.commit_message(msg)`.
- **Supply Chain & Packaging**: Multi-stage `Dockerfile` pins `python:3.14-slim` by digest, installs `requirements/runtime.lock` via `pip install --require-hashes` (no Ollama/Llama weights in the default stack), runs as non-root `voiceguard`, and isolates optional STT (`faster-whisper`).

## 5. Invariants, Concurrency and Edge Conditions
- **Best-Effort & Fail-Closed Modes**: `AI_ENABLED` is the master switch (`AI_REQUIRED=true` cannot activate disabled AI). With default `AI_REQUIRED=false`, AI `FAILED`, `TIMEOUT`, `INCONCLUSIVE`, or `429` rate limits preserve deterministic outcomes (`COMPLIANT`, `NEEDS_REVIEW`, `NON_COMPLIANT`) and record `ai_status`. With `AI_REQUIRED=true`, failures fail closed to `INCONCLUSIVE`. `NON_COMPLIANT` is never downgraded; deterministic `NEEDS_REVIEW` is never cleared to `COMPLIANT`.
- **Adversarial & Evidence Guards**: `ContextBuilder` masks PII, strips prompt-injection directives, and excludes future turns. `validate_llm_result` rejects fabricated quotes or unknown policies. `run_demo.py` normalizes evidence with `redact_sensitive_text()` (e.g., `[REDACTED_CARD]`).
- **Concurrency & Ordering**: Duplicate `event_id` returns `202`; `(call_id, sequence_number)` conflicts return `409`; out-of-order turns wait/retry without advancing `last_processed_sequence`; malformed Kafka payloads route to DLQ (`events_dlq=0`).

## 6. Empirical Benchmarks and Performance Metrics
Measured on Windows 11 (`bash scripts/run_eval.sh`, isolated Compose without `ai` profile):
- **Live Proxy Run**: **`21s`** script total (**`31.79s`** PowerShell wall time), exit `0`; `call-demo-review-005` (`demo-c5-e1`) executed live proxy inference (`model=openai/gpt-oss-20b`, `ai_status=VIOLATION_SUSPECTED`, `guard_status=SAFE`, `latency_ms=1153.74`), `events_dlq=0`.
- **Unreachable Proxy Run** (`AI_API_BASE_URL=http://127.0.0.1:9/v1`): **`19s`** script total (**`29.19s`** PowerShell wall time), exit `0`; `demo-c5-e1` recorded `ai_status=FAILED` while preserving `call-demo-review-005` as `NEEDS_REVIEW` and all deterministic findings, `events_dlq=0`.
- **Verification**: `ruff check src tests scripts benchmarks` (`All checks passed!`), local `pytest -m "not integration" -q` (`136 passed, 1 skipped, 4 deselected`), and offline Docker `voiceguard:dev` (`--network none`) `pytest -m "not integration" -q` (`136 passed, 1 skipped, 4 deselected`).

## 7. Trade-Off Analysis and Scalability Limits
The hosted Cloudflare AI proxy removes multi-gigabyte local Ollama startup from the default path while keeping evaluator setup zero-credential. Proxy free-tier quotas (1,000 req/day per model; 2,000 TPM safety) cap sustained hybrid throughput, and single-broker Kafka (`RF=1`) / single-instance PostgreSQL remain non-HA.

## 8. AI Assistance Audit Log
Antigravity IDE coding agent assisted with integrating the Cloudflare proxy transport, best-effort aggregation, test updates, and verification; all checks and timed runs were executed locally in this session.
