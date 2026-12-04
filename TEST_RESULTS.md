# VoiceGuard Verification & Test Results

All commands below were executed on branch `fix/voiceguard-correctness` after the second-stage remediation edits.

## 1. Static Analysis (`ruff`)
- **Command**: `.\.venv\Scripts\python.exe -m ruff check src tests datasets scripts benchmarks migrations`
- **Exit Code**: `0`
- **Result**: `All checks passed!`

## 2. Unit & System Invariant Suite (`AI_ENABLED=false`)
- **Command**: `$env:AI_ENABLED="false"; .\.venv\Scripts\python.exe -m pytest tests/unit tests/invariants -v`
- **Exit Code**: `0`
- **Result**: **58 passed**, 0 failed, 0 skipped, 1 warning (`StarletteDeprecationWarning`) in `14.41s`.
- **Includes**:
  - `tests/unit/test_second_stage_remediation.py` (9 comprehensive regression tests covering Priorities 1–10)
  - `tests/unit/test_security_and_hardening_regression.py` (7 tests)
  - `tests/unit/test_rule_engine.py` (8 tests)
  - `tests/invariants/test_system_invariants.py` (8 tests)
  - `tests/unit/test_api.py` (3 tests), `test_dataset_adapters.py` (3 tests), `test_demo_and_migrations.py` (2 tests), `test_llm_client.py` (5 tests), `test_llm_trust_and_evaluator.py` (1 test), `test_logging_redaction.py` (2 tests), `test_policy_registry.py` (6 tests), `test_redis_cache.py` (2 tests), `test_worker_reliability.py` (2 tests).

## 3. Live PostgreSQL + Kafka KRaft Integration Suite
- **Stack**: `docker compose up --build -d --wait postgres kafka api outbox worker`
- **Command**: `.\.venv\Scripts\python.exe -m pytest tests/integration -v`
- **Exit Code**: `0`
- **Result**: **4 passed**, 0 failed, 0 skipped in `3.78s`:
  - `test_live_pipeline_end_to_end_via_api_kafka_postgres` — PASSED (updated to use `API_WORKFLOW_TOKEN` for `workflow-events`)
  - `test_concurrent_event_and_duplicate_ingestion_real_postgres_kafka` — PASSED
  - `test_concurrent_workers_same_call_and_multipartition_ordering_real_postgres` — PASSED
  - `test_outbox_recovery_crash_dlq_policy_pinning_and_rollback_real_postgres_kafka` — PASSED

## 4. Prior First-Stage Benchmark & Demo Baseline
- **3-Stage Locust Benchmark** (`scripts/run_benchmark.py --profile all`, executed prior to second-stage edits): `0.0%` HTTP fail, `100.0%` audited (`616/616`, `1,243/1,243`, `1,053/1,053`), `0` DLQ, `0` lag, `0` duplicate findings, exit code `0`. (Not re-run after second-stage edits; `validate_benchmark_thresholds()` unit-verified for lag, duplicate findings, and processing failures.)
- **Docker Demo** (`docker compose run --rm demo`): Passed cleanly (`0.84s`) prior to second-stage edits; after second-stage `routes.py` provenance binding, re-running against the pre-existing persistent DB volume returned `409 Conflict` on the previously seeded `demo-c1-wf-1` due to `payload_hash` change (because `docker compose down -v` is prohibited).
