# VoiceGuard AI & Regression Test Results

## Automated Verification Summary (Branch `feat/voiceguard-mandatory-contextual-ai`)

1. **Ruff Lint Check**:
   - Command: `.venv\Scripts\python.exe -m ruff check src tests datasets scripts benchmarks migrations`
   - Result: Passed (`All checks passed!`, exit code `0`).
2. **Unit & System Invariant Suite (`tests/unit` + `tests/invariants`)**:
   - Existing suite + new `tests/unit/test_mandatory_contextual_ai.py` (6 scenarios):
     - `67 passed` in existing unit/invariant suite (`18.56s`)
     - `6 passed` in `tests/unit/test_mandatory_contextual_ai.py` (`2.83s`)
   - Verified: Policy registry + Redis checksum cache eviction, `context_builder.py` PII masking & no-future-turns & truncation fail-closed, `LLAMA_GUARD_CATEGORY_MAP`, `ai_worker.py` retry/exhaustion/`audit_generation` stale guard, `POST /api/v1/calls/{call_id}/complete`, paginated masked dashboard APIs, `evaluate_adapter_hybrid`, and 9 benchmark profiles.
3. **Alembic Migrations**:
   - `test_alembic_fresh_and_incremental_upgrade` verified `0001_initial -> 0002_outbox_lease -> 0003_security_hardening -> 0004_mandatory_ai` (`ai_review_tasks` table created).
4. **Frontend Build (`frontend/`)**:
   - Command: `npm install && npm run build` (`tsc && vite build`)
   - Result: Exit code `0`, production bundle emitted to `frontend/dist/`.
5. **Live Docker Compose Integration Tests (`tests/integration`)**:
   - Stack: `postgres`, `kafka`, `api`, `outbox`, `worker`, `ai-worker` (all 6 healthy).
   - Command: `.venv\Scripts\python.exe -m pytest tests/integration -v`
   - Result: `4 passed` (`5.17s`).
6. **Live Host & Docker Ollama Verification (`llama3.2:3b` + `llama-guard3:1b`)**:
   - `check_ollama_readiness` and Docker `GET /api/v1/monitoring/ollama`: `reachable: true`, `context_model_available: true` (`llama3.2:3b`), `guard_model_available: true` (`llama-guard3:1b`), `installed_models: ["llama-guard3:1b", "llama3.2:3b", "gemma3:4b", "llama3:latest"]`.
   - Live `evaluate_context` (`llama3.2:3b` + `llama-guard3:1b`): `AIStatus.VIOLATION_SUSPECTED`, `guard_status="UNSAFE"`, `32477.744 ms`, `error=None`.
7. **Live Smoke Benchmark (`scripts/run_benchmark.py --profile smoke`)**:
   - `563` Locust requests, `0.0%` HTTP failure rate, `415/415` (`100.0%`) audited, `0` DLQ, `0` outbox failures, `0` Kafka consumer lag, `0` duplicate findings, `41.83` API RPS (`P95=290.0ms`, `P99=410.0ms`).
