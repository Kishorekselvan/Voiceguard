# VoiceGuard Verification & Test Results

All commands below were executed on branch `fix/voiceguard-correctness` after the Final Two-Issue Correctness Patch.

## 1. Static Analysis & Compilation
- **Command**: `.\.venv\Scripts\python.exe -m ruff check src tests datasets scripts benchmarks migrations` → Exit Code `0` (`All checks passed!`)
- **Command**: `.\.venv\Scripts\python.exe -m compileall -q src tests datasets scripts benchmarks migrations` → Exit Code `0`

## 2. Focused Two-Issue Regression Suite
- **Command**: `$env:AI_ENABLED="false"; .\.venv\Scripts\python.exe -m pytest tests/unit/test_final_two_issue_patch.py -v`
- **Exit Code**: `0`
- **Result**: **4 passed**, 0 failed, 0 skipped in `2.00s`:
  - `test_h01_scenario_a_and_e_historical_reviewer_transfer_fails_closed` — PASSED
  - `test_h01_scenario_b_c_d_trusted_transfers_and_override_of_reviewer_transfer` — PASSED
  - `test_h02_scenario_a_inconclusive_run_without_violations_blocks_compliant` — PASSED
  - `test_h02_scenarios_b_c_d_e_mixed_audit_and_violation_precedence` — PASSED

## 3. Full Unit & System Invariant Suite (`AI_ENABLED=false`)
- **Command**: `$env:AI_ENABLED="false"; .\.venv\Scripts\python.exe -m pytest tests/unit tests/invariants -v`
- **Exit Code**: `0`
- **Result**: **67 passed**, 0 failed, 0 skipped, 2 warnings (`StarletteDeprecationWarning`) in `17.61s`.

## 4. Live PostgreSQL + Kafka KRaft Integration Suite
- **Stack**: `docker compose up --build -d --wait postgres kafka api outbox worker`
- **Command**: `.\.venv\Scripts\python.exe -m pytest tests/integration -v`
- **Exit Code**: `0`
- **Result**: **4 passed**, 0 failed, 0 skipped in `4.10s`.

## 5. Remaining Limitations
- The 3-stage Locust benchmark (`scripts/run_benchmark.py --profile all`) and `docker compose run --rm demo` were not re-executed after this final two-issue patch.
