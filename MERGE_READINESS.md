# VoiceGuard Merge Readiness Assessment

**Branch**: `fix/voiceguard-correctness`  
**Base Branch**: `main` (`46d5356`)  
**Verdict**: **SAFE TO MERGE** (to `main` as a remediated prototype; production deployment requires conditions below)

## 1. Verification Gate Summary
- `ruff check src tests datasets scripts benchmarks migrations`: **PASSED** (`0` issues)
- `pytest tests/unit tests/invariants -v` (`AI_ENABLED=false`): **49 passed, 0 failed, 0 skipped** (`14.00s`)
- `pytest tests/integration -v` (live PostgreSQL 16 + Kafka 3.9 KRaft): **4 passed, 0 failed, 0 skipped** (`3.76s`)
- `alembic current` on live PostgreSQL: **`0003_security_hardening (head)`**
- `docker compose run --rm demo`: **PASSED** (`[ASSERTIONS PASSED]`, `0.84s`)
- `python -u scripts/run_benchmark.py --profile all`: **PASSED** (`exit code 0`, `0.0%` HTTP fail, `100.0%` audited across all 3 stages, `0` DLQ, `0` lag, `0` duplicate findings)

## 2. Intentional Breaking Changes to Note Before Merge
- `AuditStatus.VIOLATION_FOUND` was replaced with `AuditStatus.NON_COMPLIANT`. Any downstream consumer of `GET /api/v1/calls/{call_id}`, `GET /api/v1/calls/{call_id}/audit`, or `voiceguard.audit-results` expecting `VIOLATION_FOUND` must be updated to `NON_COMPLIANT`.
- Transcript `metadata` containing verification/escalation status keys is now rejected with `422 Unprocessable Entity`; callers must submit verification/escalation state transitions via authenticated `POST /api/v1/calls/{call_id}/workflow-events`.
- Database schema requires running Alembic upgrade `0002_outbox_lease` → `0003_security_hardening`.

## 3. Production Deployment Conditions (Outside Prototype Scope)
- Deploy using `docker-compose.prod.yml` with rotated non-default `API_INGEST_TOKEN`, `API_WORKFLOW_TOKEN`, `API_REVIEWER_TOKEN`, and `POSTGRES_PASSWORD`.
- Terminate TLS at an upstream reverse proxy/ingress.
- Scale API workers and Kafka partitions (>1) horizontally before targeting 100,000 calls/day (~116 events/s steady state; single-node measured ceiling is `70.89` HTTP RPS / `49.32` audited events/s).
