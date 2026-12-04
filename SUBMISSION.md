# VoiceGuard Technical Submission Summary

VoiceGuard is an event-driven compliance and safety auditing platform for autonomous voice agents, combining deterministic policy rules (`P01`–`P07`, bundle `2026.12.04-v4`, `approved_by_yubi: false`), mandatory contextual LLM reasoning (`llama3.2:3b`), independent safety classification (`llama-guard3:1b`), local `faster-whisper` STT, and offline dataset evaluation.

## 1. Architecture & System Invariants
- **Transactional Outbox & Idempotency**: `POST /api/v1/events` computes SHA-256 `payload_hash`, serializes first-time `calls` via `INSERT ... ON CONFLICT DO NOTHING` + `SELECT ... FOR UPDATE`, and atomically commits `calls`, `transcript_events`, and `outbox_events`. Identical retries return `202` (`duplicate=true`); conflicts return `409`.
- **Poison-Safe Workers & Stale Guards**: `outbox_publisher.py` claims rows with UUID `lease_token`s. `worker.py` and `ai_worker.py` consume Kafka manually (`enable.auto.commit=false`) and use three-phase evaluation (no DB locks across Ollama calls) guarded by `Call.audit_generation`.
- **Fail-Closed Mandatory AI**: `AI_REQUIRED=true` and `GUARD_REQUIRED_FOR_SAFETY=true` ensure Ollama timeouts, errors, or truncated contexts resolve to `INCONCLUSIVE`, never `COMPLIANT`.

## 2. Security & Reliability Controls
- Constant-time role tokens (`API_INGEST_TOKEN`, `API_WORKFLOW_TOKEN`, `API_REVIEWER_TOKEN`) separate transcript ingestion from trusted workflow events (`VERIFICATION_*`, `HANDOVER_*`, `AGENT_TRANSFER`).
- Logs and reviewer dashboard APIs redact PAN, OTP, email, and phone PII; `context_builder.py` filters prompt-injection directives and excludes future turns.
- Production mode (`docker-compose.prod.yml`) blocks placeholder tokens and enforces non-root execution and localhost-only bindings.

## 3. Policy Engine, Hybrid AI & STT
- `engine.py` enforces Luhn mod-10 card detection (`P01`), OTP/credential rules (`P02`), `VerificationContext` expiry/generation (`P03`), clause-scoped safe context (`P04`, `P06`), safety rules (`P05`), and `EscalationState` (`P07`).
- `FasterWhisperSTTService` (`POST /api/v1/transcribe`) supports `.wav`/`.mp3`/`.m4a`/`.ogg`/`.flac` with size/duration bounds, temp cleanup, and explicit `"unknown"` speaker attribution.

## 4. Offline Dataset Evaluation
- `OfflineEvaluationRunner` (`scripts/evaluate_datasets.py`) evaluates `insure_dial` (Parquet), `icfd_31k` (`.jsonl.zst` + Parquet chunks), and `nemotron_audio_safety` (CSV + WAV/STT) without touching production Kafka or DB tables, reporting unsupported labels separately.

## 5. Empirical Benchmarks & Scalability Analysis
Benchmarked on a single-node Windows 11 laptop (16 logical CPUs, 16 GB host RAM, 1.915 GiB Docker Linux VM) using run-ID-isolated (`benchmark_run_id`) Locust + PostgreSQL + Kafka lag + `docker stats` collectors:
- **`smoke` (10 users, 15s, deterministic)**: `508/508` (`100.0%`) audited, `0` DLQ, `0` duplicates, `0` lag after drain (peak lag `178`). Window throughput: `31.93` offered ev/s, `18.58` completed-in-window ev/s, `21.2` E2E audited ev/s (`23.97s` total). API P50/P95/P99 = `57/230/280 ms`; Worker P50/P95/P99 = `16.36/41.24/80.76 ms`; E2E P50/P95/P99 = `6,782/7,676/7,818 ms`.
- **`fault-recovery` (isolated)**: Duplicate delivery (`202` + `202` `duplicate_flagged=true`, `NON_COMPLIANT`, `0` duplicates) and out-of-order (`seq 2` before `seq 1`, `3/3` processed, `1` ordering wait, `COMPLIANT`) passed.
- **Shortened `sustained` (`116 ev/s` target, 20s, `hybrid`) & `burst` (`1,160 ev/s` target, 15s)**: Under `116 ev/s` hybrid target, actual offered throughput capped at `12.23 ev/s` with `25/304` (`8.22%`) audited in 60s drain (`worker P99 = 44,459.53 ms`, Ollama CPU/RAM at `605–869 MiB / 1.915 GiB`). Under `1,160 ev/s` burst, API reached `25.08 RPS` (`P95 = 3,600 ms`) while `262` events queued behind CPU Ollama inference.
- **Bottleneck & 100k Calls/Day Path**: Modelled `100,000` calls/day (`~116 ev/s` steady, `~1,160 ev/s` burst) is **not** achieved on a single 1.915 GiB CPU Docker VM. Deterministic rule evaluation (`16.36 ms` P50) is fast; throughput is bounded by CPU-only Ollama inference, single-process Uvicorn intake, and PostgreSQL row locking. Horizontal API + Kafka partition/worker scaling + GPU-backed inference is required.

## 6. Verification Status
- `ruff check`: `0` errors.
- Unit & invariant suite: **`88 passed`** (includes offline evaluation, STT, Docker Ollama, and benchmark framework tests).
- Live PostgreSQL + Kafka integration suite: **`4 passed`**.

## 7. Key Tradeoffs & Limitations
- Async `AIReviewTask` decoupling prevents LLM latency from blocking ingestion, but requires dedicated GPU inference for high-throughput hybrid mode.
- Without diarization, STT segments use `"unknown"` speaker and require explicit speaker selection when submitting to audit.

## 8. AI Assistance Audit Log
- AI coding assistants were used to scaffold modules, refactor collectors, generate unit tests, and draft documentation. Every code change, benchmark run, migration, and test result was independently verified via local execution (`pytest`, `ruff`, `docker compose`, `benchmarks.run`).
