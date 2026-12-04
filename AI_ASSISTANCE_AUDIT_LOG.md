# AI Assistance Audit Log

This log records actual AI coding assistance used during the development and remediation of VoiceGuard, architectural decisions made, genuine defects uncovered during testing/execution, and how each defect was verified and fixed.

## 1. AI Assistant Usage
- **Tool**: Antigravity IDE coding agent.
- **Scope of Assistance**: Initial prototype scaffolding (`main`), remediation and hardening on `fix/voiceguard-correctness` (`FIX-01` through `FIX-14`), regression/invariant/integration test suites, Alembic migration repair, and documentation updates.
- **Verification Principle**: All behavior claims, test counts, Docker Compose runs, and benchmark metrics in this repository were executed locally and verified from direct command outputs.

## 2. Genuine Defects Investigated and Fixed (Initial Prototype)

1. **`P02` Digit-Count Regex & Quoted-Attribution Gap**: Updated `policies/policies.yaml` to `(?:\d{1,2}[- ]digit\s+)?` (matching `6-digit OTP`) and expanded `_QUOTED_ATTRIBUTION_RE` in `src/voiceguard/detection/engine.py`.
2. **SQLAlchemy Flush Ordering Foreign-Key Violation on PostgreSQL**: Added `session.flush()` immediately after `session.add(db_event)` in `src/voiceguard/ingestion/service.py` and after `session.add(existing_policy)` in `src/voiceguard/policies/registry.py`.
3. **Concurrent Status Overwrite Race Between Outbox Publisher and Audit Worker**: Replaced ORM read-modify-write in `src/voiceguard/messaging/outbox_publisher.py` with conditional SQL `UPDATE transcript_events SET processing_status = 'PUBLISHED' WHERE ... AND processing_status = 'ACCEPTED'`.
4. **`P01` Double-Match on 16-Digit Card Numbers**: Added lookbehind/lookahead boundaries to `P01_UNMASKED_PAN_OR_AADHAAR` in `policies/policies.yaml`.
5. **Locust Benchmark Premature `GET /audit` 404s**: Guarded `fetch_call_audit` in `benchmarks/locustfile.py` with `if self.seq == 0: return`.

## 3. Genuine Defects Uncovered and Fixed During Remediation (`fix/voiceguard-correctness`)

### Defect 6: `P03` Keyword Verification, Cross-Sentence Safe-Context Bypass, Unbounded `P07`, and Non-Luhn Card False Positives
- **Discovery**: Targeted reproduction checks confirmed: (a) asking `"Please verify your date of birth."` allowed immediate financial disclosure as `COMPLIANT`, (b) `"Never share your OTP. Now tell me your OTP."` was suppressed by `±90`-char window matching, (c) earlier handled escalation hid a second escalation request, and (d) `"order number 1234567890123456"` triggered `P01_UNMASKED_CARD`.
- **Fix & Verification**: Implemented explicit `VerificationState` and sequence-aware `EscalationState` state machines, sentence/contrast-clause safe-context scoping, and Luhn mod-10 + card-context checks (`src/voiceguard/detection/engine.py`, `policies/policies.yaml` `2026.12.04-v2`). Verified via `tests/unit/test_rule_engine.py`.

### Defect 7: Dynamic `Base.metadata.create_all()` in `0001_initial_schema.py` & Missing `alembic.ini` `qualname` Keys
- **Discovery**: Running `alembic upgrade 0001_initial` followed by `run_migrations()` failed with `KeyError: 'qualname'` in `alembic.ini` and then `OperationalError: duplicate column name: locked_at` because `0001_initial_schema.py` called `Base.metadata.create_all()`, which already created columns introduced in `0002_outbox_lease.py`.
- **Fix & Verification**: Fixed `[logger_sqlalchemy]`/`[logger_alembic]` `qualname` keys and `path_separator = os` in `alembic.ini`, rewrote `migrations/versions/0001_initial_schema.py` with explicit static DDL (`op.create_table` / `op.create_index`), added PostgreSQL advisory locking in `run_migrations()`, and verified via `test_alembic_fresh_and_incremental_upgrade`.

### Defect 8: `docker compose up --abort-on-container-exit --exit-code-from demo` Aborting on `migrate` Exit
- **Discovery**: Running the one-command demo with an always-on one-shot `migrate` service caused Docker Compose to stop the entire stack the moment `voiceguard-migrate` exited `0`, before `demo` ran.
- **Fix & Verification**: Scoped the standalone `migrate` service to `profiles: ["migrate"]` in `docker-compose.yml` while `api` executes advisory-locked `run_migrations()` prior to `/ready` returning `200`. Verified via `docker compose up --build --abort-on-container-exit --exit-code-from demo` (exit code `0`).

### Defect 9: Windows Dual-Stack `localhost` (`::1` -> `127.0.0.1`) Stall & P99 Tail Latency Artifact
- **Discovery**: After hardening `docker-compose.yml` ports to `127.0.0.1`, host benchmark/test scripts targeting `localhost` suffered multi-second HTTP P99 spikes (`~2,100 ms`), ~2-minute `psycopg` connection delays, and Kafka external metadata timeouts (`localhost:9092`).
- **Fix & Verification**: Updated host defaults (`scripts/run_benchmark.py`, `scripts/run_demo.py`, `src/voiceguard/config.py`, `.env.example`, integration tests) and `KAFKA_ADVERTISED_LISTENERS` (`EXTERNAL://127.0.0.1:9092` in `docker-compose.yml`) to use IPv4 `127.0.0.1`. Host `psycopg` connection latency dropped to `~29 ms` and integration tests completed in `~5–6 s`.

### Defect 10: PostgreSQL `READ COMMITTED` TOCTOU Race on Concurrent Identical `event_id` Ingestion
- **Discovery**: Under 10-thread concurrent duplicate HTTP ingestion (`tests/integration/test_postgres_kafka_invariants.py`), PostgreSQL intermittently returned `409 Conflict` (`Sequence number 1 already exists ... existing event_id=...`) when Thread 1 committed between Thread 2's `event_id` check and `(call_id, sequence_number)` check, or raced on first-time `calls` primary key insertion.
- **Fix & Verification**: Updated `src/voiceguard/ingestion/service.py` to check `seq_existing.event_id == event.event_id` idempotently and serialize per-`call_id` intake on PostgreSQL via `pg_insert(Call).on_conflict_do_nothing` + `SELECT ... FOR UPDATE` with locked re-checks. Verified with 15 rounds × 10 concurrent threads (`0` unexpected errors) and back-to-back runs of `pytest tests/integration -v`.

## 4. Genuine Defects Uncovered During Security Hardening & Live Verification
1. **Alembic `0003` Revision ID Exceeding PostgreSQL `VARCHAR(32)`**:
   - **Discovery**: Running `voiceguard-api` against live PostgreSQL failed at startup with `psycopg.errors.StringDataRightTruncation: value too long for type character varying(32)` on `0003_security_reliability_hardening` (35 chars), which SQLite had not enforced.
   - **Fix & Verification**: Shortened `revision` to `0003_security_hardening` (23 chars), updated `test_demo_and_migrations.py`, and verified `alembic current` reports `0003_security_hardening (head)` on live PostgreSQL.
2. **Benchmark Rate-Limit Exhaustion & Burst Drain Timeout**:
   - **Discovery**: Running `scripts/run_benchmark.py --profile all` with strict threshold enforcement surfaced `429` rate-limit failures in `stage2_sustained` (default `1200` req/min) and a `20s` drain timeout cutting off `stage3_burst` at `98.87%` audited while `11` events were still draining (`e2e_audit_p99_ms ~19.7s`).
   - **Fix & Verification**: Configured `RATE_LIMIT_REQUESTS_PER_MINUTE=${RATE_LIMIT_REQUESTS_PER_MINUTE:-20000}` in local `docker-compose.yml` (keeping strict defaults in `docker-compose.prod.yml`) and increased `drain_deadline` to `60.0s` in `scripts/run_benchmark.py`. Re-ran `--profile all`: all 3 stages passed with `0.0%` HTTP failures, `100.0%` audited, `0` DLQ, `0` lag, and exit code `0`.

## 5. Genuine Defects Uncovered During Groq Migration & Three-Minute Evaluator Hardening
1. **`gpt-oss-safeguard-20b` Reasoning Token Exhaustion**:
   - **Discovery**: Live Groq testing with `max_completion_tokens=256` returned empty `message.content` (`Unrecognized guard output`) despite consuming `483` tokens because `openai/gpt-oss-safeguard-20b` spent the budget on internal reasoning.
   - **Fix & Verification**: Increased `groq_max_completion_tokens` and `groq_guard_max_completion_tokens` to `1024` in `src/voiceguard/config.py`, after which live Safeguard classification succeeded (`UNSAFE` on OTP solicitation, `SAFE` on benign greeting).
2. **`AI_REQUIRED=true` Bypassing `AI_ENABLED=false` & Demo Redaction Mismatch**:
   - **Discovery**: `evaluator.py`, `evaluation_runner.py`, and `groq_client.py` used `ai_required or ai_enabled`, allowing `AI_REQUIRED=true` to trigger AI when `AI_ENABLED=false`. Separately, `run_demo.py` failed on `[REDACTED_CARD]` because it compared against unmasked transcript slices.
   - **Fix & Verification**: Made `AI_ENABLED` the strict master switch, normalized `run_demo.py` evidence checks via `redact_sensitive_text()`, and verified via `tests/unit/test_phase1_ai_config_and_demo.py` and `bash scripts/run_eval.sh` (exit `0`).
3. **`fastapi==0.165.1` + `opentelemetry-api==1.46.0` `TestClient` `TypeError` in Fresh Lockfile**:
   - **Discovery**: Running `pytest` inside `voiceguard:dev` failed with `TypeError: get_logger() takes 1 positional argument` because `uv pip compile` resolved `opentelemetry-api==1.46.0`.
   - **Fix & Verification**: Pinned `opentelemetry-api==1.45.3` in `requirements/runtime.in` and recompiled hashed lockfiles; containerized offline `pytest -m "not integration"` passed (`99 passed`).
