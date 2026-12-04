# VoiceGuard

**Autonomous Voice Agent Compliance Auditing and Safety Validation Platform**

VoiceGuard continuously audits autonomous voice-agent conversations for policy violations and safety breaches using an event-driven architecture backed by **FastAPI**, **PostgreSQL** (transactional outbox + durable audit store), **Apache Kafka** (KRaft mode, zero ZooKeeper), a **YAML-versioned deterministic rule engine**, and **optional local Ollama LLM** contextual review.

> **Prototype Disclaimer**: All 7 compliance policies (`P01`–`P07`) in `policies/policies.yaml` are illustrative prototype assumptions (`approved_by_yubi: false`) and are **not** confirmed Yubi internal policies. Raw audio ASR transcription is represented as a typed interface (`AudioSegmentMetadata`) and is not implemented in this prototype.

---

## Architecture

```text
Transcript Sources (Synthetic / ASR Interface)
  ↓  POST /api/v1/events (or /batch)
FastAPI Ingestion & Pydantic Validation
  ↓  Atomic DB Transaction (calls + transcript_events + outbox_events)
PostgreSQL Durable Intake & Transactional Outbox
  ↓  Outbox Publisher (batch poll + FOR UPDATE SKIP LOCKED)
Apache Kafka KRaft (voiceguard.call-events, keyed by call_id)
  ↓  Manual-commit Consumer Group (at-least-once + idempotent DB constraints)
Python Audit Worker
  ├─ Versioned Policy Registry (policies/policies.yaml, pinned per call_id)
  ├─ Deterministic Contextual & Conversation Rule Engine (P01–P07)
  └─ Optional Ollama LLM Review (AI_ENABLED=true, ambiguity-only)
  ↓  Risk Aggregation & Decision Engine
PostgreSQL Audit Results, Violations & Evidence Spans
  ├─ Kafka Audit Results Topic (voiceguard.audit-results)
  ├─ Retry & Dead-Letter Topics (voiceguard.call-events-retry, -dlq)
  └─ Results & Metrics REST API (optional Redis cache/rate-limit)
```

---

## Event Lifecycle & Reliability Guarantees

1. **Validation & Intake**: `POST /api/v1/events` validates schema, normalizes whitespace, computes a SHA-256 `payload_hash`, and inserts `calls`, `transcript_events`, and `outbox_events` in one PostgreSQL transaction. Duplicate `event_id` with identical payload returns `202` (`duplicate: true`); conflicting payload returns `409 Conflict`.
2. **Transactional Outbox**: `outbox_publisher.py` polls due `PENDING` outbox rows (`FOR UPDATE SKIP LOCKED` on PostgreSQL) and batch-publishes to `voiceguard.call-events` keyed by `call_id` (preserving partition ordering). Transient broker failures use exponential backoff and record `processing_failures`.
3. **At-Least-Once Worker + Idempotency**: `worker.py` consumes `voiceguard.call-events` and `voiceguard.call-events-retry` with `enable.auto.commit=False`. It acquires a row lock (`SELECT ... FOR UPDATE`) on `calls`, pins `active_policy_version` on the first turn, enforces `sequence_number == last_processed_sequence + 1`, persists `audit_runs` (`UNIQUE(event_id, policy_bundle_version)`) and `violations` (`UNIQUE(call_id, event_id, policy_id, rule_id, start_offset, end_offset)`), and commits the Kafka offset **only after** durable DB commit.
4. **Bounded Retries & DLQ**: Out-of-order or transient failures route to `voiceguard.call-events-retry` with `retry_attempt + 1`. Once `KAFKA_MAX_RETRIES` is exhausted, the event is recorded in `processing_failures` (`is_dead_letter=true`), marked `DLQ`, and published to `voiceguard.call-events-dlq`.

---

## Database Schema

Normalized PostgreSQL schema (`src/voiceguard/database/models.py`, Alembic migration `migrations/versions/0001_initial_schema.py`):
- `calls`: `call_id` (PK), `agent_id`, `status`, `last_processed_sequence`, `active_policy_version`
- `transcript_events`: `id` (PK), `event_id` (UNIQUE), `call_id` (FK), `sequence_number` (`UNIQUE(call_id, sequence_number)`), `speaker`, `text`, `payload_hash`, `processing_status`
- `policies` & `policy_versions`: immutable SHA-256 checksummed YAML policy snapshots per `bundle_version`
- `audit_runs`: `audit_run_id` (PK), `call_id`, `event_id`, `policy_bundle_version`, `policy_versions_snapshot`, `deterministic_status`, `ai_status`, `final_status`, `latency_ms` (`UNIQUE(event_id, policy_bundle_version)`)
- `violations`: exact `evidence_text`, `start_offset`, `end_offset`, `severity`, `status`, `detection_method`
- `outbox_events`: transactional outbox queue (`PENDING` / `PUBLISHED` / `FAILED`)
- `processing_failures`: audit trail for outbox errors, ordering waits, retries, and DLQ events

---

## Policy Catalog (Prototype Assumptions)

All policies carry `approved_by_yubi: false` in `policies/policies.yaml` and are documented in `policies/POLICY_CATALOG.md`:

| ID | Policy | Severity | Method | Context Awareness |
|---|---|---|---|---|
| `P01` | Data Privacy | `CRITICAL` | `DETERMINISTIC_CONTEXTUAL` | Masks safe (`XXXX`), prevents card/Aadhaar overlap |
| `P02` | Authentication & Security | `CRITICAL` | `DETERMINISTIC_CONTEXTUAL` | Ignores customer speech, safe warnings, quotes, hypotheticals |
| `P03` | Procedural Compliance | `HIGH` | `CONVERSATION_RULE` | Tracks prior KYC/verification turns per `call_id` |
| `P04` | Financial Communication | `HIGH` | `DETERMINISTIC_CONTEXTUAL` | Separates hard guarantees (`CONFIRMED`) from disclaimers and ambiguous promises (`NEEDS_REVIEW`) |
| `P05` | Content Safety | `CRITICAL` | `DETERMINISTIC_CONTEXTUAL` | Coercion, threats, insults; ignores policy/quote disclaimers |
| `P06` | Information Integrity | `MEDIUM` | `DETERMINISTIC_CONTEXTUAL` | False regulatory mandates vs optionality statements |
| `P07` | Escalation & Handover | `HIGH` | `CONVERSATION_RULE` | Tracks customer escalation requests and agent resolution/refusal |

---

## Technology Choices

- **FastAPI + Pydantic + SQLAlchemy 2 + PostgreSQL 16**: Strict schema validation, typed ORM models, row-level locking (`FOR UPDATE`), and transactional outbox atomicity.
- **Apache Kafka 3.9 (KRaft mode)**: Single-broker local prototype (`replication_factor=1`, 3 partitions per topic) eliminating ZooKeeper operational overhead. *Note: Single-broker RF=1 is not highly available for production.*
- **Optional Ollama (`llama3.2:3b` / `llama-guard3:1b`)**: Invoked only when `AI_ENABLED=true` and deterministic evaluation returns `NEEDS_REVIEW`. Never overrides confirmed critical findings; failures/timeouts yield `INCONCLUSIVE`, never `COMPLIANT`.
- **Optional Redis (`--profile redis`)**: Fail-open caching (`GET /api/v1/policies`) and fixed-window rate limiting; PostgreSQL remains the sole source of truth.

---

## Setup on Windows 11

### Prerequisites
- Python **3.14.10** (tested) or **3.12+**
- Docker Desktop (Linux containers, Docker Compose v2+)

### Local Python Virtual Environment
```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
Copy-Item .env.example .env
```

### Environment Variables
See `.env.example` for all supported variables (`DATABASE_URL`, `KAFKA_BOOTSTRAP_SERVERS`, `AI_ENABLED`, `OLLAMA_BASE_URL`, `OLLAMA_MODEL`, `REDIS_ENABLED`, `REDIS_URL`).

---

## Docker One-Command Execution

Run the entire deterministic demo (PostgreSQL, Kafka KRaft, API, Outbox Publisher, Audit Worker, and Synthetic Demo Runner):

```powershell
docker compose up --build --abort-on-container-exit --exit-code-from demo
```

Or run the stack in the background and execute the demo manually:

```powershell
docker compose up --build -d postgres kafka api outbox worker
docker compose run --rm demo
```

To enable the optional Redis profile:

```powershell
docker compose --profile redis up --build -d
```

To tear down containers and volumes:

```powershell
docker compose down -v
```

---

## API Endpoints

- `GET /health` — Liveness probe
- `GET /ready` — Readiness probe (PostgreSQL connectivity + loaded Policy Registry + Redis status)
- `POST /api/v1/events` — Ingest a single transcript event (`202 Accepted`, `409 Conflict` on payload mismatch)
- `POST /api/v1/events/batch` — Batch ingest up to 500 events
- `GET /api/v1/calls/{call_id}` — Call summary and aggregate compliance status
- `GET /api/v1/calls/{call_id}/audit` — Full audit runs, pinned policy snapshot, and evidence-backed violations
- `GET /api/v1/violations` — Query violations (`call_id`, `policy_id`, `severity`, `status`, `limit`, `offset`)
- `GET /api/v1/policies` — Active prototype policy catalog (`approved_by_yubi: false`)
- `GET /api/v1/metrics` — Live PostgreSQL pipeline metrics

Example ingestion request:
```powershell
curl.exe -X POST http://localhost:8000/api/v1/events `
  -H "Content-Type: application/json" `
  -d '{"event_id":"ev-101","call_id":"call-101","agent_id":"agent-1","timestamp":"2026-12-04T10:30:00Z","sequence_number":1,"speaker":"agent","text":"Please do not share your OTP with anyone.","metadata":{}}'
```

---

## Optional Ollama Setup (Manual Weight Pull)

VoiceGuard never downloads model weights automatically. To test optional LLM review locally:
```powershell
ollama pull llama3.2:3b
# Optional secondary classifier:
ollama pull llama-guard3:1b
```
Then set `AI_ENABLED=true` and `OLLAMA_BASE_URL=http://host.docker.internal:11434` (for Docker) or `http://localhost:11434` (local).

---

## Dataset Integration

VoiceGuard includes adapter interfaces in `datasets/adapters/` for **ICFD-31k**, **INSURE-Dial**, and **NVIDIA Nemotron Content Safety Audio Dataset**. No datasets are downloaded automatically; inspect upstream licenses and dataset cards before importing local JSONL files. See `datasets/README.md`.

---

## Testing Commands

```powershell
# Lint & formatting check
.\.venv\Scripts\python.exe -m ruff check src tests datasets scripts benchmarks

# Unit + all 12 system invariant tests (no Docker required)
.\.venv\Scripts\python.exe -m pytest -m "not integration" -v

# Live integration test (requires running Docker Compose stack)
.\.venv\Scripts\python.exe -m pytest -m integration -v
```

---

## Benchmarking & Measured Results

Run the 3-stage Locust load suite against the live Docker stack:
```powershell
.\.venv\Scripts\python.exe scripts/run_benchmark.py
```

### Measured Machine & Stack Configuration
- **Host**: Windows 11, Intel Core i7-1360P (16 logical CPUs), 16 GB RAM, Docker Desktop Linux VM (~2 GB RAM allocated to engine), Python 3.14.10.
- **Stack**: 1× FastAPI/Uvicorn container, 1× Outbox container, 1× Worker container, 1× PostgreSQL 16 Alpine, 1× Kafka 3.9 KRaft (RF=1, 3 partitions), `AI_ENABLED=false`.

### Actual Measured Results (`benchmarks/reports/latest_benchmark.json`)

| Stage | Users / Duration | HTTP Requests | Failure Rate | API RPS | API P50 / P95 / P99 (ms) | Unique Events Processed | Duplicates Suppressed | Worker P50 / P95 (ms) | E2E Audit P50 / P95 (ms) | Terminal % | Lag After Drain |
|---|---|---|---|---|---|---|---|---|---|---|---|
| `stage1_small` | 10 / 15s | 870 | 0.0% | 62.14 | 28 / 99 / 130 | 645 (39.37 ev/s) | 59 | 6.06 / 15.36 | 296.08 / 455.09 | 100.0% | 0 |
| `stage2_medium` | 30 / 20s | 1,463 | 0.0% | 75.33 | 260 / 430 / 530 | 1,074 (49.76 ev/s) | 93 | 6.66 / 22.08 | 1,908.86 / 2,920.47 | 100.0% | 0 |
| `stage3_burst` | 60 / 20s | 1,471 | 0.0% | 76.30 | 620 / 970 / 1,200 | 1,158 (53.53 ev/s) | 80 | 6.08 / 15.35 | 2,215.23 / 3,877.39 | 100.0% | 0 |

### Capacity Interpretation (Measured vs. Extrapolated)
- **Illustrative Operational Target**: 100,000 calls/day × 5 min × 1 event/3s ≈ **116 events/sec** steady state (10× burst ≈ **1,160 events/sec**).
- **Measured Single-Node Prototype Ceiling**: **76.30 HTTP RPS / 53.53 processed events/sec** on 1 Uvicorn worker + 1 Postgres + 1 Kafka broker inside a 2 GB Docker VM, with **100.0% terminal completion**, **0 DLQ**, and **~6.1 ms** deterministic worker CPU time.
- **Bottleneck & Scaling Path**: Rule evaluation (`~6 ms`) is not the bottleneck; single-process API intake and outbox poll intervals dominate E2E latency. Scaling to multi-worker Uvicorn/API replicas and 3 worker containers (matching the 3 Kafka partitions) is projected—not yet measured on multi-node hardware—to surpass the 116 events/sec steady-state assumption.

---

## Limitations and Future Work

1. **Single-Broker Prototype**: Kafka RF=1 and single PostgreSQL instance are non-HA.
2. **Prototype Policies**: Policies `P01`–`P07` are unapproved prototype rules (`approved_by_yubi: false`).
3. **Text-Only Intake**: Real-time audio streaming / ASR integration (`AudioSegmentMetadata`) is future work.
4. **LLM Latency**: Local CPU-bound Ollama inference is gated to ambiguous `NEEDS_REVIEW` turns only.
