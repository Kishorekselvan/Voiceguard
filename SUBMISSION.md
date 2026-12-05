Branch: main
Commit: 3ebd35095cde401ddb9b684313307227134c9e79
AI Mode: Hosted Cloudflare AI Proxy (AI_PROVIDER=openai_compatible, AI_REQUIRED=false; optional local Ollama under profile ai)
Tests: 136 passed, 1 skipped (unit+invariants offline); 4 passed (integration) | Cold Run: 23s (backend+frontend, proxy up)

# VoiceGuard Technical Submission

- **Repository**: https://github.com/Kishorekselvan/Voiceguard
- **Branch / Target Commit Hash**: `main` (`3ebd35095cde401ddb9b684313307227134c9e79`)

## 1. Problem Definition
Autonomous voice agents handling regulated financial workflows risk exposing sensitive customer data (`P01`), soliciting OTPs/credentials (`P02`), bypassing identity verification (`P03`), making unauthorized guarantees (`P04`), coercing callers (`P05`), misrepresenting terms (`P06`), or refusing escalation (`P07`). Manual QA cannot audit 100% of calls, while naive LLM-only checks fail open on outages or hallucinate evidence. All seven policies (`P01`–`P07`, bundle `2026.12.04-v4`, `approved_by_yubi: false`) are prototype assumptions, not confirmed Yubi internal policies.

## 2. Solution Approach with Use Case
VoiceGuard audits a lending/collections voice agent whose calls must be checked for privacy leaks, abusive language, and misinformation before a human reviews them.

1. A call transcript turn (or unlimited-item NDJSON batch via `/api/v1/batches`) is submitted to FastAPI.
2. FastAPI validates and atomically persists `transcript_events` and `outbox_events` in PostgreSQL 16; `outbox_publisher.py` publishes to Kafka (KRaft) so audits survive restarts.
3. `worker.py` runs deterministic `P01`–`P07` rules first, flagging clear violations with exact offsets and evidence.
4. Ambiguous turns go to `ai_worker.py` (`AIReviewTask`) for contextual review (`openai/gpt-oss-20b`) and safety classification (`openai/gpt-oss-safeguard-20b`) via the hosted Cloudflare proxy (`https://voiceguard-ai-proxy.kishorekselvan2005.workers.dev/v1`, header `x-voiceguard-token: voiceguard-eval`, no evaluator key needed).
5. `aggregate_decision` combines rules and AI under safety invariants (AI can escalate, never downgrade).
6. Each call receives `COMPLIANT`, `NEEDS_REVIEW`, `NON_COMPLIANT`, or `INCONCLUSIVE` with redacted evidence.
7. Reviewers inspect masked timelines and resolve `NEEDS_REVIEW` findings via the API/dashboard.

**Decision trade-offs:**
- **Rules first, AI second** — deterministic and explainable — AI only sees ambiguous turns.
- **Best-effort AI (`AI_REQUIRED=false`)** — runs never fail when a free AI tier is down — AI-only signals may be absent (status recorded; `AI_REQUIRED=true` restores fail-closed).
- **Hosted proxy instead of shipping a key** — public repo cannot hold secrets — depends on a free Cloudflare Worker.
- **Kafka + transactional outbox** — no lost or duplicate audits — more moving parts at startup.
- **Ollama optional, not default** — meets the 3-minute one-command run — local AI requires a large download.

## 3. User Interface Design
The `frontend/` React 19 + TypeScript + Vite compliance operations dashboard (served at `http://127.0.0.1:8080` via Nginx reverse proxy) provides 8 views: Overview (KPIs, SVG donut & P01–P07 charts, activity timeline), Calls (paginated search + 6-tab Call Detail with masked timeline & finding resolution), Transcript Ingestion (single + unlimited streaming JSON/JSONL batch monitor), Workflow Events, Review Queue, AI Monitoring, Policy Registry, and System Health. Role-scoped tokens stay in memory only.

## 4. System Architecture and Technical Approach
- **Durable Intake & Outbox**: FastAPI computes SHA-256 `payload_hash`, serializes `calls`, and atomically writes `transcript_events` + `outbox_events` to PostgreSQL 16; `outbox_publisher.py` publishes to `apache/kafka-native:3.9.0`.
- **Three-Phase Workers**: `worker.py` and `ai_worker.py` run deterministic rules, release DB locks, call `openai_compatible` or `ollama` (`ollama_client.py`, `AI_TIMEOUT_SECONDS=10`, `AI_MAX_RETRIES=0`), commit under `Call.audit_generation`, and commit Kafka offsets via `consumer.commit_message(msg)`.
- **Supply Chain & Packaging**: `Dockerfile` pins `python:3.14-slim` by digest, installs hash-pinned `requirements/*.lock` via `pip install --require-hashes`, and runs as non-root `voiceguard`.

## 5. Invariants, Concurrency and Edge Conditions
- **Safety & Best-Effort Invariants**: `AI_ENABLED` is the master switch. With `AI_REQUIRED=false`, `FAILED`/`TIMEOUT`/`INCONCLUSIVE`/`429` preserve deterministic outcomes; `NON_COMPLIANT` is never downgraded and deterministic `NEEDS_REVIEW` is never cleared to `COMPLIANT`.
- **Adversarial & Ordering Guards**: `ContextBuilder` masks PII, strips prompt injections, and excludes future turns; `validate_llm_result` rejects fabricated quotes. Duplicate `event_id` returns `202`; `(call_id, sequence_number)` conflicts return `409`; malformed payloads route to DLQ (`events_dlq=0`).

## 6. Empirical Benchmarks and Performance Metrics
Measured on Windows 11 (`bash scripts/run_eval.sh` / isolated Compose without `ai` profile):
- **Live Proxy Run (Backend + Frontend)**: **`23s`** script total (**`30.79s`** wall time), exit `0`, dashboard live at `http://127.0.0.1:8080`; `demo-c5-e1` executed live proxy inference (`model=openai/gpt-oss-20b`, `ai_status=VIOLATION_SUSPECTED`, `guard_status=SAFE`, `latency_ms=1107.60`), `events_dlq=0`.
- **Unreachable Proxy Run** (`AI_API_BASE_URL=http://127.0.0.1:9/v1`): **`19s`** script total (**`29.19s`** wall time), exit `0`; `demo-c5-e1` recorded `ai_status=FAILED` while preserving `call-demo-review-005` as `NEEDS_REVIEW`, `events_dlq=0`.
- **Verification**: `ruff check src tests scripts benchmarks` (`All checks passed!`), unit + invariant `pytest -m "not integration" -q` (`136 passed, 1 skipped, 4 deselected` both locally and inside `--network none` `voiceguard:dev`), and integration `pytest tests/integration -q` (`4 passed`).

## 7. AI Assistance Audit Log
- **Tools used**: Antigravity IDE coding agent (Gemini).
- **Used for**: Readiness review, timing measurements, Cloudflare proxy integration, provider refactor, tests, and docs.
- **Verified by hand / tests**: Every change gated by `ruff check`, `pytest -m "not integration" -q` (local and `--network none` Docker), `pytest tests/integration -q`, and timed `bash scripts/run_eval.sh` runs.
- **Rejected / corrected**: Earlier drafts put direct Groq config in `.env`; rejected so no Groq API key is ever needed or committed, and replaced with the key-holding proxy. Test counts and timings were re-run before recording.
