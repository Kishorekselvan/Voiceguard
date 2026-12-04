# VoiceGuard Verification & Test Results

All commands below were executed on branch `fix/voiceguard-correctness` against the final codebase.

## 1. Static Analysis (`ruff`)
- **Command**: `.\.venv\Scripts\python.exe -m ruff check src tests datasets scripts benchmarks migrations`
- **Exit Code**: `0`
- **Result**: `All checks passed!`

## 2. Unit & System Invariant Suite (`AI_ENABLED=false`)
- **Command**: `$env:AI_ENABLED="false"; .\.venv\Scripts\python.exe -m pytest tests/unit tests/invariants -v`
- **Exit Code**: `0`
- **Result**: **49 passed**, 0 failed, 0 skipped, 1 warning (`StarletteDeprecationWarning`) in `14.00s`.
- **Coverage Includes**:
  - `tests/unit/test_api.py` (3 tests)
  - `tests/unit/test_dataset_adapters.py` (3 tests)
  - `tests/unit/test_demo_and_migrations.py` (2 tests, including `0001_initial` → `0002_outbox_lease` → `0003_security_hardening`)
  - `tests/unit/test_llm_client.py` (5 tests)
  - `tests/unit/test_llm_trust_and_evaluator.py` (1 test)
  - `tests/unit/test_logging_redaction.py` (2 tests)
  - `tests/unit/test_policy_registry.py` (6 tests)
  - `tests/unit/test_redis_cache.py` (2 tests)
  - `tests/unit/test_rule_engine.py` (8 tests)
  - `tests/unit/test_security_and_hardening_regression.py` (7 consolidated regression tests covering all 24 remediation scenarios)
  - `tests/unit/test_worker_reliability.py` (2 tests)
  - `tests/invariants/test_system_invariants.py` (8 tests)

## 3. Live PostgreSQL + Kafka KRaft Integration Suite
- **Stack**: `docker compose up --build -d postgres kafka api outbox worker`
- **Migration Check**: `docker compose exec -T api alembic current` → `0003_security_hardening (head)` (exit code `0`)
- **Command**: `.\.venv\Scripts\python.exe -m pytest tests/integration -v`
- **Exit Code**: `0`
- **Result**: **4 passed**, 0 failed, 0 skipped in `3.76s`:
  - `test_live_pipeline_end_to_end_via_api_kafka_postgres` — PASSED
  - `test_concurrent_event_and_duplicate_ingestion_real_postgres_kafka` — PASSED
  - `test_concurrent_workers_same_call_and_multipartition_ordering_real_postgres` — PASSED
  - `test_outbox_recovery_crash_dlq_policy_pinning_and_rollback_real_postgres_kafka` — PASSED

## 4. Assertion-Validated Docker Demo
- **Command**: `docker compose build demo; docker compose run --rm demo`
- **Exit Code**: `0`
- **Result**: `[ASSERTIONS PASSED] All expected audit statuses, policies, offsets, and invariants verified.` (`Demo execution time: 0.84s`, bundle `2026.12.04-v3`, `AUTH_ENABLED=True`, `AI_ENABLED=False`).

## 5. Three-Stage Locust Benchmark (`--profile all`)
- **Command**: `.\.venv\Scripts\python.exe -u scripts/run_benchmark.py --profile all`
- **Exit Code**: `0` (all thresholds passed)
- **Measured Results** (`benchmarks/reports/latest_benchmark.json`):

| Stage | Users / Time | HTTP Fail % | API RPS | API P50 / P95 / P99 (ms) | Unique Events | Audited (%) | DLQ | Lag | Worker P50 (ms) | E2E P50 / P99 (ms) | Dup Findings |
|---|---|---:|---:|---|---:|---:|---:|---:|---:|---|---:|
| `stage1_smoke` | 10 / 15s | 0.0% | 59.59 | 30.0 / 130.0 / 300.0 | 616 | 616 (100.0%) | 0 | 0 | 13.56 | 4,811.85 / 7,856.45 | 0 |
| `stage2_sustained` | 30 / 25s | 0.0% | 69.66 | 240.0 / 680.0 / 860.0 | 1,243 | 1,243 (100.0%) | 0 | 0 | 12.89 | 17,326.74 / 23,198.36 | 0 |
| `stage3_burst` | 60 / 20s | 0.0% | 70.89 | 660.0 / 1,200.0 / 1,300.0 | 1,053 | 1,053 (100.0%) | 0 | 0 | 12.51 | 14,585.50 / 20,053.19 | 0 |
