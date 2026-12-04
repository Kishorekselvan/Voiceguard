# AI Assistance Audit Log

This log records actual AI coding assistance used during the development of VoiceGuard, architectural decisions made, genuine defects uncovered during testing/execution, and how each defect was verified and fixed.

## 1. AI Assistant Usage
- **Tool**: Antigravity IDE coding agent.
- **Scope of Assistance**: Scaffolding Python package layout, SQLAlchemy ORM models, FastAPI endpoints, YAML policy catalog, deterministic rule engine, Kafka KRaft outbox/worker pipeline, Locust benchmark harness, Docker Compose configuration, unit/invariant/integration tests, and documentation.
- **Verification Principle**: All behavior claims, test counts, Docker runs, and benchmark metrics in this repository were executed locally and verified from direct command outputs.

## 2. Genuine Defects Investigated and Fixed

### Defect 1: `P02` Digit-Count Regex & Quoted-Attribution Gap
- **Discovery**: Initial execution of `tests/unit/test_rule_engine.py::test_p02_positive_and_negative_with_adversarial_cases` failed on two cases:
  1. `"PLEASE SHARE YOUR 6-DIGIT OTP, RIGHT NOW!"` returned `COMPLIANT` because `P02_REQUEST_SECRET_CREDENTIAL` in `policies/policies.yaml` used `\d{4,6}[- ]digit` (matching 4–6 digit numbers like `1234-digit`) instead of `\d{1,2}[- ]digit` (matching `6-digit`).
  2. `'If someone called and asked, "tell me your OTP", that is fraud.'` triggered a false positive because `_QUOTED_ATTRIBUTION_RE` in `src/voiceguard/detection/engine.py` required the attribution verb immediately after the subject (`someone asked`) and missed `someone called and asked`.
- **Fix & Verification**: Updated `policies/policies.yaml` to `(?:\d{1,2}[- ]digit\s+)?` and expanded `_QUOTED_ATTRIBUTION_RE` to allow up to 40 non-sentence-ending characters between subject and attribution verb. Verified via `pytest -m "not integration" -v` (35 passed).

### Defect 2: SQLAlchemy Flush Ordering Foreign-Key Violation on PostgreSQL
- **Discovery**: While SQLite unit tests passed (SQLite disables foreign keys by default), running the live Docker demo against PostgreSQL returned `409 Conflict` (`outbox_events_event_id_fkey` violation: `Key (event_id) is not present in table "transcript_events"`). Because `OutboxEvent` referenced `transcript_events.event_id` via column FK without an ORM `relationship()`, SQLAlchemy flushed `outbox_events` before `transcript_events`.
- **Fix & Verification**: Added `session.flush()` immediately after `session.add(db_event)` in `src/voiceguard/ingestion/service.py` (and after `session.add(existing_policy)` in `src/voiceguard/policies/registry.py`). Verified with live Docker demo (`0` errors) and `tests/integration/test_pipeline_e2e.py` (`PASSED`).

### Defect 3: Concurrent Status Overwrite Race Between Outbox Publisher and Audit Worker
- **Discovery**: During live Docker pipeline execution, `/api/v1/metrics` reported `total_audit_runs: 12` while `events_processed: 11` and `events_pending: 1`. Inspection showed `outbox_publisher.py` checked `ev.processing_status == "ACCEPTED"` in Python, then updated the ORM object to `"PUBLISHED"`—overwriting `"PROCESSED"` if `worker` committed between the outbox Kafka publish and DB commit.
- **Fix & Verification**: Replaced the ORM read-modify-write in `src/voiceguard/messaging/outbox_publisher.py` with an atomic conditional SQL statement (`UPDATE transcript_events SET processing_status = 'PUBLISHED' WHERE event_id = ... AND processing_status = 'ACCEPTED'`). Re-verified on clean Docker run: `events_processed: 10, events_pending: 0`.

### Defect 4: `P01` Double-Match on 16-Digit Card Numbers
- **Discovery**: Live demo output for `call-demo-privacy-003` showed `4532 1100 8821 9044` matching both `P01_UNMASKED_CARD` and `P01_UNMASKED_PAN_OR_AADHAAR` (partial 12-digit match).
- **Fix & Verification**: Added lookbehind/lookahead boundaries `(?<!\d[ -])(?<!\d)...(?![ -]?\d)` to `P01_UNMASKED_PAN_OR_AADHAAR` in `policies/policies.yaml`.

### Defect 5: Locust Benchmark Premature `GET /audit` 404s
- **Discovery**: Initial Stage 2 and Stage 3 Locust runs recorded 9 HTTP `404` failures (`stage2_medium_failures.csv`) when `VoiceGuardUser` randomly picked `fetch_call_audit` before sending its first transcript event (`self.seq == 0`).
- **Fix & Verification**: Guarded `fetch_call_audit` in `benchmarks/locustfile.py` with `if self.seq == 0: return`. Re-running `scripts/run_benchmark.py` achieved `0.0%` HTTP failures across all 3 stages (3,804 total requests).
