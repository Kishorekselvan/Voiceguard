# VoiceGuard Verification & Test Results

All commands below were executed on branch `fix/voiceguard-correctness` after the Final Targeted Security and Reliability Patch (C-01, C-02, H-01, H-02).

## 1. Static Analysis & Compilation
- **Command**: `.\.venv\Scripts\python.exe -m ruff check src tests datasets scripts benchmarks migrations` → Exit Code `0` (`All checks passed!`)
- **Command**: `.\.venv\Scripts\python.exe -m compileall -q src tests datasets scripts benchmarks migrations` → Exit Code `0`

## 2. Focused Patch Regression Suite (`C-01, C-02, H-01, H-02`)
- **Command**: `$env:AI_ENABLED="false"; .\.venv\Scripts\python.exe -m pytest tests/unit/test_final_security_patch.py -v`
- **Exit Code**: `0`
- **Result**: **5 passed**, 0 failed, 0 skipped in `3.73s`:
  - `test_c01_strict_credential_separation` — PASSED
  - `test_c02_historical_reviewer_workflow_untrusted_and_preserved` — PASSED
  - `test_h01_durable_delayed_retry_no_busy_loop` — PASSED
  - `test_h01_failed_retry_schedule_preserves_offset_and_dlq_on_exhaustion` — PASSED
  - `test_h02_explicit_violation_selection_and_validation` — PASSED

## 3. Full Unit & System Invariant Suite (`AI_ENABLED=false`)
- **Command**: `$env:AI_ENABLED="false"; .\.venv\Scripts\python.exe -m pytest tests/unit tests/invariants -v`
- **Exit Code**: `0`
- **Result**: **63 passed**, 0 failed, 0 skipped, 2 warnings (`StarletteDeprecationWarning`) in `19.44s`.

## 4. Live PostgreSQL + Kafka KRaft Integration Suite
- **Stack**: `docker compose up --build -d --wait postgres kafka api outbox worker`
- **Command**: `.\.venv\Scripts\python.exe -m pytest tests/integration -v`
- **Exit Code**: `0`
- **Result**: **4 passed**, 0 failed, 0 skipped in `4.92s`:
  - `test_live_pipeline_end_to_end_via_api_kafka_postgres` — PASSED
  - `test_concurrent_event_and_duplicate_ingestion_real_postgres_kafka` — PASSED
  - `test_concurrent_workers_same_call_and_multipartition_ordering_real_postgres` — PASSED
  - `test_outbox_recovery_crash_dlq_policy_pinning_and_rollback_real_postgres_kafka` — PASSED

## 5. Remaining Limitations
- The 3-stage Locust benchmark (`scripts/run_benchmark.py --profile all`) and `docker compose run --rm demo` were not re-executed after this final patch (demo previously hit `409 Conflict` on the persistent DB's legacy `demo-c1-wf-1` row due to `payload_hash` change when `routes.py` began binding `provenance`, and `docker compose down -v` is prohibited).
