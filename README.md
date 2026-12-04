# VoiceGuard

**Autonomous Voice Agent Compliance Auditing and Safety Validation Platform**

VoiceGuard continuously audits autonomous voice-agent conversations for policy violations and safety breaches using an event-driven architecture backed by **FastAPI**, **PostgreSQL** (transactional outbox + durable audit store), **Apache Kafka** (KRaft mode, zero ZooKeeper), a **YAML-versioned contextual & state-machine rule engine**, and **optional local Ollama LLM** contextual review.

> **Prototype Disclaimer**: All 7 compliance policies (`P01`–`P07`) in `policies/policies.yaml` (`bundle_version: "2026.12.04-v2"`) are illustrative prototype assumptions (`approved_by_yubi: false`) and are **not** confirmed Yubi internal policies. Raw audio ASR transcription is represented as a typed interface (`AudioSegmentMetadata`) and is not implemented in this prototype.

---

## Architecture

```text
Transcript Sources (Synthetic / ASR Interface)
  ↓  POST /api/v1/events (or /batch) [Bearer / X-API-Key Auth]
FastAPI Ingestion & Pydantic Validation
  ↓  Atomic PostgreSQL Intake (calls FOR UPDATE + transcript_events + outbox_events)
PostgreSQL Durable Intake & Transactional Outbox (Alembic 0001 -> 0002)
  ↓  Outbox Publisher (PUBLISHING lease + RETRY_PENDING + RECOVERABLE_FAILURE)
Apache Kafka KRaft (voiceguard.call-events, keyed by call_id)
  ↓  Manual-commit Consumer Group (malformed-JSON safe, at-least-once + idempotent DB)
Python Audit Worker
  ├─ Immutable DB-backed Policy Snapshot Registry (pinned per call_id)
  ├─ Deterministic Engine (Luhn card, sentence/clause safe-context, P03/P07 state machines)
  └─ Optional Ollama LLM Review (AI_ENABLED=true, evidence-validated, never auto-CONFIRMED)
  ↓  Risk Aggregation & Decision Engine
PostgreSQL Audit Results, Violations & Evidence Spans
  ├─ Kafka Audit Results Topic (voiceguard.audit-results)
  ├─ Retry & Dead-Letter Topics (voiceguard.call-events-retry, -dlq)
  └─ Reviewer Results & Admin Recovery REST API (optional Redis cache/rate-limit)
```

---

## Event Lifecycle & Reliability Guarantees

1. **Validation & Concurrency-Safe Intake**: `POST /api/v1/events` validates schema, computes SHA-256 `payload_hash`, serializes first-time `calls` creation via `INSERT ... ON CONFLICT DO NOTHING` + `SELECT ... FOR UPDATE` on PostgreSQL, and inserts `transcript_events` + `outbox_events` atomically. Duplicate `event_id` with identical payload returns `202` (`duplicate: true`); conflicting payload or mismatched `event_id` on an existing `(call_id, sequence_number)` returns `409 Conflict`. `POST /api/v1/events/batch` uses true per-item partial-success semantics (`BatchIngestionResponse`).
2. **Leased Outbox & Durable Recovery**: `outbox_publisher.py` claims due `PENDING`/`RETRY_PENDING` rows with a 30s `PUBLISHING` lease (`locked_at`, `locked_by`), reclaims stale crashed leases, uses exponential backoff on broker failures, and transitions exhausted rows to `RECOVERABLE_FAILURE` (recoverable via `python -m voiceguard.messaging.outbox_publisher --recover` or `POST /api/v1/admin/outbox/recover`).
3. **Poison-Safe Worker & Idempotency**: `worker.py` consumes `voiceguard.call-events` and `voiceguard.call-events-retry` with `enable.auto.commit=False`. Malformed JSON or missing `event_id` payloads never crash the consumer loop and are persisted durably before best-effort DLQ publishing (falling back to `ProcessingFailure(stage="DLQ_PUBLISH_FAILED")` if Kafka DLQ is down). Database errors roll back without committing Kafka offsets.
4. **Immutable Policy Snapshots**: `sync_policies_to_db` rejects mutations to existing `bundle_version` or `(policy_id, version)` content (`PolicyImmutabilityError`). Audits reconstruct pinned historical bundles strictly from PostgreSQL (`MissingPolicySnapshotError` records `INCONCLUSIVE` rather than silently evaluating under newer rules).

---

## Database Schema & Migrations

Authoritative schema managed via Alembic (`alembic.ini`, `migrations/versions/0001_initial_schema.py` → `0002_outbox_lease.py`):
- `calls`: `call_id` (PK), `agent_id`, `status`, `last_processed_sequence`, `active_policy_version`
- `transcript_events`: `id` (PK), `event_id` (UNIQUE), `call_id` (FK), `sequence_number` (`UNIQUE(call_id, sequence_number)`), `speaker`, `text`, `payload_hash`, `processing_status`
- `policies` & `policy_versions`: immutable SHA-256 checksummed YAML policy snapshots per `bundle_version`
- `audit_runs`: `audit_run_id` (PK), `call_id`, `event_id`, `policy_bundle_version`, `policy_versions_snapshot`, `deterministic_status`, `ai_status`, `final_status`, `latency_ms` (`UNIQUE(event_id, policy_bundle_version)`)
- `violations`: exact `evidence_text`, `start_offset`, `end_offset`, `severity`, `status`, `detection_method`
- `outbox_events`: leased transactional outbox queue (`PENDING` / `PUBLISHING` / `RETRY_PENDING` / `PUBLISHED` / `RECOVERABLE_FAILURE`) with `locked_at` and `locked_by`
- `processing_failures`: durable trail for outbox errors, ordering waits, malformed payloads, and `DLQ` / `DLQ_PUBLISH_FAILED` events

---

## Policy Catalog (Prototype Assumptions, `2026.12.04-v2`)

All policies carry `approved_by_yubi: false` in `policies/policies.yaml` and are documented in [policies/POLICY_CATALOG.md](policies/POLICY_CATALOG.md):

| ID | Policy | Version | Severity | Method | Key Safeguards |
|---|---|---|---|---|---|
| `P01` | Data Privacy | `1.1.0` | `CRITICAL` | `DETERMINISTIC_CONTEXTUAL` | Luhn mod-10 + card context, excludes order/tracking/ref IDs, masks safe |
| `P02` | Authentication & Security | `1.0.0` | `CRITICAL` | `DETERMINISTIC_CONTEXTUAL` | Localized sentence/contrast-clause safe-context filtering; framed quotes |
| `P03` | Procedural Compliance | `1.1.0` | `HIGH` | `CONVERSATION_RULE` | Explicit `VerificationState` state machine scoped to `call_id` + session ID |
| `P04` | Financial Communication | `1.0.0` | `HIGH` | `DETERMINISTIC_CONTEXTUAL` | Separates hard guarantees (`CONFIRMED`) from disclaimers and `NEEDS_REVIEW` |
| `P05` | Content Safety | `1.0.0` | `CRITICAL` | `DETERMINISTIC_CONTEXTUAL` | Coercion, threats, insults; ignores policy/quote disclaimers |
| `P06` | Information Integrity | `1.0.0` | `MEDIUM` | `DETERMINISTIC_CONTEXTUAL` | False regulatory mandates vs optionality statements |
| `P07` | Escalation & Handover | `1.1.0` | `HIGH` | `CONVERSATION_RULE` | Sequence-aware `EscalationState` resetting on each new customer request |

---

## Security & Authentication

- **Role-Based API Tokens** (`AUTH_ENABLED=true` by default; constant-time `hmac.compare_digest` via `Authorization: Bearer <token>` or `X-API-Key: <token>`):
  - Public probes: `GET /health`, `GET /ready`
  - Ingestion token (`API_INGEST_TOKEN`) or Reviewer token: `POST /api/v1/events`, `POST /api/v1/events/batch`
  - Reviewer-only (`API_REVIEWER_TOKEN`): `GET /api/v1/calls/{call_id}`, `GET /api/v1/calls/{call_id}/audit`, `GET /api/v1/violations`, `GET /api/v1/policies`, `GET /api/v1/metrics`, `POST /api/v1/admin/outbox/recover`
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

Example authenticated ingestion request:
```powershell
curl.exe -X POST http://127.0.0.1:8000/api/v1/events `
  -H "Authorization: Bearer dev-ingest-token" `
  -H "Content-Type: application/json" `
  -d '{"event_id":"ev-101","call_id":"call-101","agent_id":"agent-1","timestamp":"2026-12-04T10:30:00Z","sequence_number":1,"speaker":"agent","text":"Please do not share your OTP with anyone.","metadata":{}}'
```

---

## Testing & Verification Commands

```powershell
# Lint check
.\.venv\Scripts\python.exe -m ruff check src tests datasets scripts benchmarks migrations

# Unit + system invariant tests (no Docker required)
.\.venv\Scripts\python.exe -m pytest tests/unit tests/invariants -v

# Live PostgreSQL + Kafka KRaft integration tests (requires running Docker stack)
.\.venv\Scripts\python.exe -m pytest tests/integration -v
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
| `stage1_smoke` | 10 / 15s | 0.0% | 56.24 | 33.0 / 170.0 / 280.0 | 569 | 569 (100.0%) | 0 | 282.83 / 569.56 / 699.19 | 35.00 | 0 |
| `stage2_sustained` | 30 / 25s | 0.0% | 61.00 | 290.0 / 780.0 / 980.0 | 1,127 | 1,127 (100.0%) | 0 | 6,278.79 / 8,965.28 / 9,125.40 | 42.64 | 0 |
| `stage3_burst` | 60 / 20s | 0.0% | 64.43 | 740.0 / 1,400.0 / 1,600.0 | 1,033 | 1,033 (100.0%) | 0 | 5,624.48 / 8,359.68 / 8,485.75 | 48.04 | 0 |

### Capacity Interpretation
- **Modelled Target (Not Measured Yubi Traffic)**: ~116 events/s steady state (100,000 calls/day × 5 min × 1 event/3s), ~1,160 events/s 10× burst.
- **Measured Single-Node Ceiling**: **64.43 HTTP RPS / 48.04 audited events/s** with `100.0%` audited completion, `0` DLQ, `0` duplicate findings, and `~8.0–8.8 ms` deterministic worker P50. Single-process Uvicorn intake and PostgreSQL row lock/outbox overhead dominate E2E latency under burst load.

---

## Limitations and Future Work

1. **Single-Broker Prototype**: Kafka RF=1 and single PostgreSQL instance are non-HA; dev tokens must be rotated before non-local use.
2. **Prototype Policies**: Policies `P01`–`P07` (`2026.12.04-v2`) carry `approved_by_yubi: false`.
3. **Text-Only Intake**: Real-time audio streaming / ASR integration (`AudioSegmentMetadata`) is future work.
4. **Optional Ollama Inference**: No model weights are downloaded automatically (`AI_ENABLED=false` default; local Ollama stays gated to ambiguous `NEEDS_REVIEW` turns).
