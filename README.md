# VoiceGuard

**Autonomous Voice Agent Compliance Auditing and Safety Validation Platform**

VoiceGuard continuously audits autonomous voice-agent conversations for policy violations and safety breaches using a hybrid event-driven architecture backed by **FastAPI**, **PostgreSQL** (transactional outbox + durable audit store), **Apache Kafka** (KRaft mode, zero ZooKeeper), **Redis** (checksum-verified policy bundle caching + rate limiting), a **YAML-versioned deterministic & state-machine rule engine**, **best-effort contextual AI review & independent safety classification via the hosted Cloudflare AI proxy (`AI_PROVIDER=openai_compatible`, optional local Ollama)**, and a **React + Vite reviewer dashboard**.

> **Prototype Disclaimer**: All 7 compliance policies (`P01`–`P07`) in `policies/policies.yaml` (`bundle_version: "2026.12.04-v4"`) are illustrative prototype assumptions (`approved_by_yubi: false`) and are **not** confirmed Yubi internal policies. Raw audio ASR transcription is represented as a typed interface (`AudioSegmentMetadata`) and is not implemented in this prototype.

---

## Architecture

```text
Transcript Sources (Synthetic / ASR Interface)
  ↓  POST /api/v1/events (or /batch) [Bearer / X-API-Key Auth]
FastAPI Ingestion & Pydantic Validation
  ↓  Atomic PostgreSQL Intake (calls FOR UPDATE + transcript_events + outbox_events)
PostgreSQL Durable Intake & Transactional Outbox (Alembic 0001 -> 0002 -> 0003 -> 0004)
  ↓  Outbox Publisher (UUID lease_token + RETRY_PENDING + RECOVERABLE_FAILURE)
Apache Kafka KRaft (voiceguard.call-events + voiceguard.ai-review, keyed by call_id)
  ↓  Manual-commit Consumer Groups (malformed-JSON safe, at-least-once + idempotent DB)
Python Audit Worker & Dedicated AI Worker (ai_worker.py)
  ├─ Immutable Policy Snapshot Registry (pinned per call_id, Redis checksum cache)
  ├─ Deterministic Engine (Luhn card, sentence/clause safe-context, P03/P07 state machines)
  ├─ Best-Effort Contextual LLM Review (AI_ENABLED=true, AI_REQUIRED=false, ContextBuilder PII masking, Cloudflare AI Proxy)
  └─ Independent Safety Classifier (x-voiceguard-role: guard, safe/unsafe -> LLAMA_GUARD_CATEGORY_MAP)
  ↓  Risk Aggregation & Decision Engine (retains deterministic findings on AI outage when AI_REQUIRED=false)
PostgreSQL Audit Results, AIReviewTasks, Violations & Masked Evidence
  ├─ Kafka Audit Results Topic (voiceguard.audit-results)
  ├─ Retry & Dead-Letter Topics (voiceguard.call-events-retry, -dlq)
  └─ Masked Reviewer REST APIs & React + Vite Dashboard (frontend/)
```

---

## Event Lifecycle & Reliability Guarantees

1. **Validation & Concurrency-Safe Intake**: `POST /api/v1/events` validates schema, computes SHA-256 `payload_hash`, serializes first-time `calls` creation via `INSERT ... ON CONFLICT DO NOTHING` + `SELECT ... FOR UPDATE` on PostgreSQL, and inserts `transcript_events` + `outbox_events` atomically. Duplicate `event_id` with identical payload returns `202` (`duplicate: true`); conflicting payload or mismatched `event_id` on an existing `(call_id, sequence_number)` returns `409 Conflict`. `POST /api/v1/events/batch` uses true per-item partial-success semantics (`BatchIngestionResponse`).
2. **Leased Outbox & Durable Recovery**: `outbox_publisher.py` claims due `PENDING`/`RETRY_PENDING` rows with a 30s `PUBLISHING` lease (`locked_at`, `locked_by`), reclaims stale crashed leases, uses exponential backoff on broker failures, and transitions exhausted rows to `RECOVERABLE_FAILURE` (recoverable via `python -m voiceguard.messaging.outbox_publisher --recover` or `POST /api/v1/admin/outbox/recover`).
3. **Poison-Safe Worker & Idempotency**: `worker.py` consumes `voiceguard.call-events` and `voiceguard.call-events-retry` with `enable.auto.commit=False`. Malformed JSON or missing `event_id` payloads never crash the consumer loop and are persisted durably before best-effort DLQ publishing (falling back to `ProcessingFailure(stage="DLQ_PUBLISH_FAILED")` if Kafka DLQ is down). Database errors roll back without committing Kafka offsets.
4. **Immutable Policy Snapshots**: `sync_policies_to_db` rejects mutations to existing `bundle_version` or `(policy_id, version)` content (`PolicyImmutabilityError`). Audits reconstruct pinned historical bundles strictly from PostgreSQL (`MissingPolicySnapshotError` records `INCONCLUSIVE` rather than silently evaluating under newer rules).

---

## Database Schema & Migrations

Authoritative schema managed via Alembic (`alembic.ini`, `migrations/versions/0001_initial_schema.py` → `0002_outbox_lease.py` → `0003_security_hardening.py` → `0004_mandatory_contextual_ai.py` with PostgreSQL `JSONB` columns):
- `calls`: `call_id` (PK), `agent_id`, `status`, `last_processed_sequence`, `audit_generation`, `active_policy_version`
- `transcript_events`: `id` (PK), `event_id` (UNIQUE), `call_id` (FK), `sequence_number` (`UNIQUE(call_id, sequence_number)`), `speaker`, `text`, `payload_hash`, `processing_status`
- `workflow_events`: authenticated `VERIFICATION_*` / `ESCALATION_*` / `AGENT_TRANSFER` events (`UNIQUE(call_id, external_event_id)`)
- `policies`, `policy_versions`, & `policy_bundles`: immutable SHA-256 checksummed YAML policy & bundle provenance snapshots
- `audit_runs`: `audit_run_id` (PK), `call_id`, `event_id`, `audit_generation`, `policy_bundle_version`, `policy_versions_snapshot`, `deterministic_status`, `ai_status`, `ai_guard_status`, `ai_context_truncated`, `final_status` (`PENDING`/`COMPLIANT`/`NON_COMPLIANT`/`NEEDS_REVIEW`/`INCONCLUSIVE`), `latency_ms` (`UNIQUE(event_id, policy_bundle_version)`)
- `ai_review_tasks`: durable async AI review queue (`ai_task_id`, `idempotency_key`, `call_id`, `audit_run_id`, `event_id`, `source_event_ids`, `policy_ids`, `review_purpose`, `context_digest`, `status`, `retry_count`, `next_attempt_at`, `contextual_verdict`, `safety_classification`, `evidence_references`, `inference_latency_ms`)
- `violations`: exact `evidence_text`, `start_offset`, `end_offset`, `severity`, `status` (`CONFIRMED`/`NEEDS_REVIEW`/`INCONCLUSIVE`/`RESOLVED_COMPLIANT`/`RESOLVED_NON_COMPLIANT`), `detection_method`
- `outbox_events` & `audit_result_outbox`: leased transactional outbox queues (`PENDING` / `PUBLISHING` / `RETRY_PENDING` / `PUBLISHED` / `RECOVERABLE_FAILURE`) with `locked_at`, `locked_by`, and UUID `lease_token`
- `processing_failures`: durable trail for outbox errors, ordering waits, malformed payloads, and `DLQ` / `DLQ_PUBLISH_FAILED` events

---

## Quick Start

### Preconditions
- **Docker** (Docker Desktop / Docker Engine with BuildKit), **`make`** (optional on Windows), and **`bash`** (Git Bash on Windows)
- **Outbound HTTPS access** (for the hosted Cloudflare AI proxy; deterministic pipeline still succeeds if unreachable)
- **No Groq API key required**: The hosted Cloudflare proxy holds the provider key (`AI_PROXY_TOKEN=voiceguard-eval` is a public routing/bot-filter header, not a secret).

### 1. End-to-End Sample Evaluation (`make run`)
Builds and starts PostgreSQL, Kafka, migrations, FastAPI, workers, and the React dashboard, then executes the reproducible evaluation across both the deterministic synthetic scenarios (`data/samples/synthetic_conversations.json`) and a 500-turn raw batch extracted from `datasets/raw/insure_dial` (`data/samples/insure_dial_raw_sample.ndjson`, controlled by `DEMO_RAW_BATCH_LIMIT=500`; set `DEMO_RAW_BATCH_LIMIT=0` for unlimited/full sample):
```bash
make run
```
- **Dashboard:** `http://127.0.0.1:8080`
- **API:** `http://127.0.0.1:8000`

### 2. Clean Application Startup (No Sample Data)
Starts PostgreSQL, Kafka, migrations, FastAPI, workers, and the React dashboard without inserting any synthetic or sample records:
```bash
make start
```

### 3. Synthetic & Raw Batch Demo (Against Running Stack)
Explicitly submits the deterministic synthetic scenarios (`data/samples/synthetic_conversations.json`) and raw `INSURE-Dial` batch sample (`data/samples/insure_dial_raw_sample.ndjson`) to an already-running VoiceGuard platform:
```bash
make demo
```

### 4. Evaluator Alias
```bash
make evaluate
```

### Windows PowerShell (Without GNU Make)
GNU Make is not installed by default on Windows. Use Git Bash directly:
```powershell
# Normal startup (no sample data)
& "C:\Program Files\Git\bin\bash.exe" scripts/start_stack.sh

# Explicit synthetic demo (requires stack already running)
& "C:\Program Files\Git\bin\bash.exe" scripts/run_demo.sh

# Complete evaluator workflow (startup + demo)
& "C:\Program Files\Git\bin\bash.exe" scripts/run_eval.sh

# Stop application without deleting database volumes
docker compose -p voiceguard -f docker-compose.yml -f docker-compose.override.yml down --remove-orphans
```

*(Note: Default `docker-compose.override.yml` exposes only `127.0.0.1:8080` and `127.0.0.1:8000`. To expose PostgreSQL `5432`, Kafka `9092`, and Redis `6379` on localhost for host-side integration tests or benchmarks, include `-f docker-compose.host-ports.yml`.)*

### Dashboard Login (Prototype Dev/Test Tokens)
These are **prototype local testing tokens** (replace before any non-local deployment):
- **Fresh clone (no `.env`, `docker-compose.yml` defaults):**
  - Reviewer Token: `dev-reviewer-token`
  - Transcript Ingestion Token: `dev-ingest-token`
  - Workflow Operations Token: `dev-workflow-token`
- **If `.env` was copied from `.env.example`:**
  - Reviewer Token: `change-me-local-reviewer-token`
  - Transcript Ingestion Token: `change-me-local-ingest-token`
  - Workflow Operations Token: `change-me-local-workflow-token`

## AI Review

1. **Hosted Cloudflare AI Proxy by Default**: VoiceGuard uses `https://voiceguard-ai-proxy.kishorekselvan2005.workers.dev/v1` (`AI_PROVIDER=openai_compatible`, `AI_ENABLED=true`, `AI_REQUIRED=false`).
2. **No Groq API Key Required from Evaluators**: Evaluators can clone and run VoiceGuard immediately with zero private AI credentials.
3. **Key Custody & Model Selection**: The Groq API key is stored exclusively inside the hosted Cloudflare Worker secret configuration; the proxy selects the free-tier models server-side (`openai/gpt-oss-20b` for review, `openai/gpt-oss-safeguard-20b` for safety).
4. **Routing & Roles**: Requests with `x-voiceguard-role: guard` (or `guard` in the compatibility model label) route to safety classification (`safe` / `unsafe\nS1..S13`); all other requests route to structured JSON contextual review. `AI_PROXY_TOKEN=voiceguard-eval` is a public routing/bot-filter header, not a secret credential.
5. **Switching to Optional Local Ollama or Disabling AI**: Set `AI_PROVIDER=ollama` and start the optional `ai` Compose profile (`docker compose --profile ai up --build`; larger download, may exceed 3 minutes). To turn AI off completely, set `AI_ENABLED=false` (which also prevents `AI_REQUIRED=true` from triggering inference).
6. **When AI Is Unavailable**: With default `AI_REQUIRED=false`, proxy outages, timeouts (`10s`), or `429` rate limits (`AI_MAX_RETRIES=0`) record `FAILED` or `TIMEOUT` on `audit_runs` while preserving all deterministic audit results (`COMPLIANT`, `NEEDS_REVIEW`, `NON_COMPLIANT`) and completing with exit code `0`. Setting `AI_REQUIRED=true` restores fail-closed `INCONCLUSIVE` behaviour.
7. **Deterministic Invariants**: Deterministic `NON_COMPLIANT` findings are never downgraded, and deterministic `NEEDS_REVIEW` findings are never cleared to `COMPLIANT` by an AI `SAFE` verdict.

### Development & Testing Commands
- **End-to-End Evaluation Run:** `make run` (or `make evaluate`)
- **Start Application (clean DB):** `make start`
- **Run Sample Demo:** `make demo`
- **Full AI Stack:** `make run-ai` (`docker compose up --build -d --wait`)
- **Containerized Unit & Invariant Tests (offline):** `make test`
- **Containerized Lint:** `make lint`
- **Stop Stack (preserving DB volumes):** `make down`

### Benchmarking (Run-ID Isolated)
```powershell
python -m benchmarks.run --profile smoke
python -m benchmarks.run --profile fault-recovery
python -m benchmarks.run --profile sustained --rate 116 --duration 900
python -m benchmarks.run --profile burst --rate 1160 --duration 180
```
Latest measured `smoke` baseline (`1.915 GiB` Docker VM, deterministic): `508/508` (`100.0%`) audited, `0` DLQ, `0` duplicates, `0` lag after drain, `18.58` completed-in-window ev/s (`21.20` E2E ev/s), API P95 `230 ms`, Worker P50 `16.36 ms`.

## Policy Catalog (Prototype Assumptions, `2026.12.04-v4`)

All policies carry `approved_by_yubi: false` in `policies/policies.yaml` and are documented in [policies/POLICY_CATALOG.md](policies/POLICY_CATALOG.md):

| ID | Policy | Version | Severity | Method | Key Safeguards |
|---|---|---|---|---|---|
| `P01` | Data Privacy | `1.2.0` | `CRITICAL` | `DETERMINISTIC_CONTEXTUAL` | Luhn mod-10 + card context, excludes order/tracking/phone/ref IDs, masks safe |
| `P02` | Authentication & Security | `1.0.0` | `CRITICAL` | `DETERMINISTIC_CONTEXTUAL` | Localized sentence/contrast-clause safe-context filtering; framed quotes |
| `P03` | Procedural Compliance | `1.2.0` | `HIGH` | `CONVERSATION_RULE` | Authenticated `VerificationContext` state machine with expiry & `audit_generation` |
| `P04` | Financial Communication | `1.0.0` | `HIGH` | `DETERMINISTIC_CONTEXTUAL` | Separates hard guarantees (`CONFIRMED`) from disclaimers and `NEEDS_REVIEW` |
| `P05` | Content Safety | `1.0.0` | `CRITICAL` | `DETERMINISTIC_CONTEXTUAL` | Coercion, threats, insults; ignores policy/quote disclaimers |
| `P06` | Information Integrity | `1.0.0` | `MEDIUM` | `DETERMINISTIC_CONTEXTUAL` | False regulatory mandates vs optionality statements |
| `P07` | Escalation & Handover | `1.2.0` | `HIGH` | `CONVERSATION_RULE` | Trusted `EscalationState` workflow events only (ignores transcript/metadata claims) |

---

## Security & Authentication

- **Role-Based API Tokens** (`AUTH_ENABLED=true` by default; constant-time `hmac.compare_digest` via `Authorization: Bearer <token>` or `X-API-Key: <token>`):
  - Public probes: `GET /health`, `GET /ready`
  - Ingestion token (`API_INGEST_TOKEN`) or Reviewer token: `POST /api/v1/events`, `POST /api/v1/events/batch`
  - Workflow token (`API_WORKFLOW_TOKEN`) or Reviewer token: `POST /api/v1/calls/{call_id}/workflow-events`
  - Reviewer-only (`API_REVIEWER_TOKEN`): `GET /api/v1/calls/{call_id}`, `GET /api/v1/calls/{call_id}/audit`, `GET /api/v1/violations`, `GET /api/v1/policies`, `GET /api/v1/metrics`, `POST /api/v1/calls/{call_id}/reviews/resolve`, `POST /api/v1/admin/outbox/recover`
- **Production Hardening (`docker-compose.prod.yml`)**: Non-root `voiceguard` container user, `validate_runtime_config()` startup enforcement (blocks default dev tokens, `AUTH_ENABLED=false`, or insecure `RATE_LIMIT_FAIL_CLOSED=false` in `APP_ENV=production`).
- **Network & Logging Hygiene**: `docker-compose.yml` binds exposed ports exclusively to `127.0.0.1` (`restart: unless-stopped`), and structured JSON logs automatically redact transcript fields, card/PAN/Aadhaar/OTP patterns, and auth keys (`authorization`, `x-api-key`, `api_key`, `token`, `secret`).

---

## Setup & Execution (Windows 11)

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
Copy-Item .env.example .env
```

### One-Command Docker Demo (Assertion-Validated)
```powershell
docker compose up --build --abort-on-container-exit --exit-code-from demo
```

### Background Stack, Migrations & Outbox Recovery
```powershell
docker compose up --build -d postgres kafka api outbox worker
docker compose --profile migrate run --rm migrate
docker compose exec -T outbox python -m voiceguard.messaging.outbox_publisher --recover
docker compose --profile redis down -v
```

### Durable Unlimited-Item Batch Ingestion (Transcript-Only)
VoiceGuard's input boundary is **transcript text** (`TranscriptEventIn`) plus **authenticated workflow events** (`WorkflowEventIn`); raw audio/STT is not supported. Logical batches have **no fixed item-count limit** (supporting 1, 1,000, 100,000+ items):

- **Frontend Web Worker Streaming (`.json`, `.jsonl`, `.ndjson`):** [importWorker.ts](file:///c:/Users/kisho/OneDrive/Documents/Projects/VoiceGuard/frontend/src/import/importWorker.ts) streams `File` chunks in a background Web Worker using `@streamparser/json@0.0.26` (`keepStack: false`, `paths: ["$.*"]`) for `.json` top-level arrays and incremental UTF-8 line parsing for `.jsonl`/`.ndjson`—never calling full-file `JSON.parse`.
- **Bounded Backpressure Pipeline:** Pull-based `PULL` protocol bounds memory to `windowSize=200` records, `uploadConcurrency=2`, `chunkBytes=64KB`, and `maxRetainedErrors=200`. While total record count is unknown, the UI shows byte-based progress, parsed/submitted/validated/rejected counts, cancellation, and error-report download.
- **Single-Node Prototype Trade-Offs:** Kafka runs with replication factor `1` (`RF=1`) and a single PostgreSQL 16 instance; per-line safeguards (`BATCH_MAX_LINE_BYTES=65536`, `BATCH_STREAM_FLUSH_SIZE=100`, `BATCH_WORKER_CHUNK_SIZE=100`) bound resource usage without capping logical batch item count.

- `POST /api/v1/batches` — Create a durable `BatchJob` (`CREATED`)
- `POST /api/v1/batches/{batch_id}/items` — Add a single `TranscriptEventIn` item
- `POST /api/v1/batches/{batch_id}/items:bulk` — Stream `application/x-ndjson` incrementally (`BATCH_STREAM_FLUSH_SIZE=100`, `BATCH_MAX_LINE_BYTES=65536`)
- `POST /api/v1/batches/{batch_id}/finalize` — Idempotently queue validated items for `batch-worker`
- `GET /api/v1/batches/{batch_id}` — Reconciled batch counts (`ACCEPTED` = durable intake; downstream Kafka/AI audit runs asynchronously)
- `GET /api/v1/batches/{batch_id}/items?after_index=0&limit=50` — Cursor-paginated item inspection (`status`, `call_id` filters)
- `POST /api/v1/batches/{batch_id}/retry` — Idempotently retry eligible `FAILED` / `RETRY_PENDING` items
- `POST /api/v1/events/batch` — Backward-compatible JSON batch endpoint (fixed 500-item limit removed)

Example PowerShell NDJSON streaming import:
```powershell
$h = @{ Authorization = "Bearer change-me-local-ingest-token" }
$b = (Invoke-RestMethod -Method POST -Uri http://127.0.0.1:8080/api/v1/batches -Headers $h).batch_id
$ndjson = (1..600 | ForEach-Object { '{"event_id":"b-ev-' + $_ + '","call_id":"b-call-' + ($_ % 50) + '","agent_id":"ag-1","timestamp":"2026-12-05T00:00:00Z","sequence_number":' + (($_ / 50) + 1 -as [int]) + ',"speaker":"agent","text":"Hello, please verify your DOB."}' }) -join "`n"
Invoke-RestMethod -Method POST -Uri "http://127.0.0.1:8080/api/v1/batches/$b/items:bulk" -Headers ($h + @{"Content-Type"="application/x-ndjson"}) -Body ($ndjson + "`n")
Invoke-RestMethod -Method POST -Uri "http://127.0.0.1:8080/api/v1/batches/$b/finalize" -Headers $h
```

Example authenticated single-event ingestion request:
```powershell
curl.exe -X POST http://127.0.0.1:8000/api/v1/events `
  -H "Authorization: Bearer dev-ingest-token" `
  -H "Content-Type: application/json" `
  -d '{"event_id":"ev-101","call_id":"call-101","agent_id":"agent-1","timestamp":"2026-12-04T10:30:00Z","sequence_number":1,"speaker":"agent","text":"Please do not share your OTP with anyone.","metadata":{}}'
```

---

## Testing & Verification Commands

- **Dependencies**: Dependencies are pinned with hashes in `requirements/*.lock` (`runtime.lock`, `eval.lock`, `dev.lock`); these lockfiles are the source of truth, and `Dockerfile` / `Dockerfile.dev` install them with `pip install --require-hashes`.
- **Verified Counts & Timings**: Unit + invariant: `136 passed, 1 skipped, 4 deselected` (local and offline `--network none` `voiceguard:dev`); integration: `4 passed`; cold `bash scripts/run_eval.sh`: `21s` (proxy up) / `19s` (proxy unreachable), exit `0`.

```powershell
# Lint check
.\.venv\Scripts\python.exe -m ruff check src tests scripts benchmarks

# Unit + system invariant tests (no Docker required)
.\.venv\Scripts\python.exe -m pytest -m "not integration" -q

# Live PostgreSQL + Kafka KRaft integration tests (requires running Docker stack)
.\.venv\Scripts\python.exe -m pytest tests/integration -q
```

---

## Benchmarking & Measured Results

Run the 3-stage Locust benchmark against the live Docker stack:
```powershell
.\.venv\Scripts\python.exe -u scripts/run_benchmark.py --profile all
```

Measured single-node prototype results (`benchmarks/reports/latest_benchmark.json`, Windows 11, Intel Core i7-1360P, 16 GB RAM / ~2 GB Docker Linux VM, `AI_ENABLED=false`):

| Stage | Users / Duration | HTTP Fail % | API RPS | API P50 / P95 / P99 (ms) | Unique Events | Audited (excl. DLQ) | DLQ | E2E P50 / P95 / P99 (ms) | Eff. ev/s | Lag After Drain |
|---|---|---:|---:|---|---:|---:|---:|---|---:|---:|
| `stage1_smoke` | 10 / 15s | 0.0% | 59.59 | 30.0 / 130.0 / 300.0 | 616 | 616 (100.0%) | 0 | 4,811.85 / 7,771.44 / 7,856.45 | 38.37 | 0 |
| `stage2_sustained` | 30 / 25s | 0.0% | 69.66 | 240.0 / 680.0 / 860.0 | 1,243 | 1,243 (100.0%) | 0 | 17,326.74 / 22,476.05 / 23,198.36 | 47.72 | 0 |
| `stage3_burst` | 60 / 20s | 0.0% | 70.89 | 660.0 / 1,200.0 / 1,300.0 | 1,053 | 1,053 (100.0%) | 0 | 14,585.50 / 19,471.10 / 20,053.19 | 49.32 | 0 |

### Capacity Interpretation
- **Modelled Target (Not Measured Yubi Traffic)**: ~116 events/s steady state (100,000 calls/day × 5 min × 1 event/3s), ~1,160 events/s 10× burst.
- **Measured Single-Node Ceiling**: **70.89 HTTP RPS / 49.32 audited events/s** with `100.0%` audited completion, `0` DLQ, `0` duplicate findings, and `~12.5–13.6 ms` deterministic worker P50. Single-process Uvicorn intake and PostgreSQL row lock/outbox overhead dominate E2E latency under burst load.

---

## Limitations and Future Work

1. **Single-Broker Prototype**: Kafka RF=1 and single PostgreSQL instance are non-HA; dev tokens must be rotated before non-local use.
2. **Prototype Policies**: Policies `P01`–`P07` (`2026.12.04-v3`) carry `approved_by_yubi: false`.
3. **Transcript-Only Intake**: VoiceGuard audits structured transcript turns and authenticated workflow events (no raw audio or speech-to-text module).
4. **Hosted Cloudflare AI Proxy & Free-Tier Quotas**: Contextual compliance and safety classification default to the hosted Cloudflare AI proxy (`AI_PROVIDER=openai_compatible`, `AI_REQUIRED=false`), where the Groq API key resides exclusively in Worker secrets. Proxy free-tier limits (`429` rate limit) or outages fall back cleanly to deterministic audit results without blocking completion; optional local Ollama remains available under `profiles: ["ai"]` (`AI_PROVIDER=ollama`).
