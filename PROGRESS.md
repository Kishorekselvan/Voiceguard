# VoiceGuard Implementation Progress

## Phase 0: Environment Inspection
- **OS**: Windows 11, Intel Core i7-1360P (16 logical CPUs), 16 GB RAM.
- **Python**: Python 3.14.10 in project-local `.venv`.
- **Docker**: Docker Engine 29.10.1, Docker Compose v5.8.1 (Linux containers, ~2 GB VM RAM).
- **Ollama**: Installed locally (`0.40.20`); no new model weights downloaded automatically.

## Phases 1–6: Initial Prototype (`main` @ `46d5356`)
- Implemented FastAPI ingestion/query API, PostgreSQL ORM + transactional outbox, Apache Kafka 3.9 KRaft broker, deterministic rule engine (`P01`–`P07`), optional Ollama evaluator, optional Redis cache/rate-limiter, dataset adapter interfaces, unit/invariant/integration tests, and Locust benchmark harness.

## Remediation & Hardening (`fix/voiceguard-correctness`)
1. **Detection & Policy Correctness (`FIX-01`, `FIX-02`, `FIX-03`, `FIX-04`, `FIX-08`, `FIX-13`)**:
   - Replaced keyword-based P03 verification checks with explicit `VerificationState` state machine scoped to `call_id` + `verification_session_id` (`engine.py`, `policies.yaml` v1.1.0).
   - Scoped `_is_safe_context` strictly to the matched sentence/sub-clause (`but`/`however`/`yet`) and separated safe attributed quotes from unframed `NEEDS_REVIEW` quotes.
   - Added sequence-aware `EscalationState` state machine (`P07` v1.1.0) resetting cleanly on new customer escalation requests.
   - Implemented Luhn mod-10 card validation + card-context verification + non-card identifier exclusion (`P01` v1.1.0).
   - Added `validate_llm_result()` enforcing active `policy_id` membership, verbatim transcript `evidence_quote`, and non-promotion of `NEEDS_REVIEW` (`evaluator.py`, `ollama_client.py`).
   - Enforced strict policy version immutability (`PolicyImmutabilityError`) and DB snapshot reconstruction without fallback (`MissingPolicySnapshotError` -> `INCONCLUSIVE`) in `registry.py`.
2. **Messaging, Concurrency & Ingestion Hardening (`FIX-05`, `FIX-06`, `FIX-07`)**:
   - Added outbox `PUBLISHING` leases (`locked_at`, `locked_by`), `RETRY_PENDING`/`RECOVERABLE_FAILURE` lifecycle, stale lease reclamation, and `--recover` / `/api/v1/admin/outbox/recover` recovery.
   - Hardened `ConfluentKafkaConsumer` + `worker.py` against malformed JSON, missing `event_id`, `SQLAlchemyError` (no offset commit before DB commit), and DLQ publish failures (`DLQ_PERSISTED_ONLY` + `ProcessingFailure`).
   - Converted `POST /api/v1/events/batch` to true per-item partial-success semantics (`BatchIngestionResponse`).
   - Fixed PostgreSQL concurrent duplicate ingestion TOCTOU race in `ingestion/service.py` via `pg_insert(Call).on_conflict_do_nothing`, `SELECT ... FOR UPDATE`, and `seq_existing.event_id` comparison.
3. **Security, Migrations, Integration, Demo & Benchmarks (`FIX-09`, `FIX-10`, `FIX-11`, `FIX-12`, `FIX-14`)**:
   - Added role-based constant-time token auth (`auth.py`), secret/auth-header log redaction (`logging.py`), localhost-only port bindings, and `restart: unless-stopped` (`docker-compose.yml`).
   - Replaced dynamic `Base.metadata.create_all` in `0001_initial_schema.py` with explicit DDL, added `0002_outbox_lease.py`, PostgreSQL advisory lock in `run_migrations()`, and fixed `alembic.ini` / `migrations/env.py`.
   - Fixed Windows dual-stack `localhost` (`::1` -> `127.0.0.1`) IPv6 fallback stalls in host scripts and Kafka external advertised listener.
   - Added `validate_demo_results()` in `scripts/run_demo.py`, real PostgreSQL+Kafka integration tests (`tests/integration/test_postgres_kafka_invariants.py`), and separated audited vs. DLQ/failure metrics + sanitized reports (`scripts/run_benchmark.py`).
4. **Verification & Documentation**:
   - Verified `ruff check`, all unit/invariant tests, `AI_ENABLED=false` suite, real PostgreSQL+Kafka integration suite, assertion-validated Docker demo, and 3-stage Locust benchmark.
   - Updated `README.md`, `SUBMISSION.md`, `policies/POLICY_CATALOG.md`, `AI_ASSISTANCE_AUDIT_LOG.md`, and created `REMEDIATION_REPORT.md`.
