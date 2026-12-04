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
   - Verified `ruff check`, all 49 unit/invariant tests (`AI_ENABLED=false`), 4 real PostgreSQL+Kafka integration tests, assertion-validated Docker demo, and 3-stage Locust benchmark.
   - Updated `README.md`, `SUBMISSION.md`, `policies/POLICY_CATALOG.md`, `AI_ASSISTANCE_AUDIT_LOG.md`.

## Security Hardening & Production-Readiness Remediation (`fix/voiceguard-correctness` v2)
1. **Trust Boundaries & Auth (`Section 3, 15, 20`)**:
   - Separated untrusted transcript metadata from authenticated workflow events (`POST /api/v1/calls/{call_id}/workflow-events` protected by `API_WORKFLOW_TOKEN` / `API_REVIEWER_TOKEN`).
   - Enforced `MAX_METADATA_BYTES=4096`, `MAX_METADATA_DEPTH=4`, `MAX_METADATA_COLLECTION_LEN=25`, and rejection of verification/escalation keys in `metadata`.
   - Added `AgentMismatchError` (`AGENT_TRANSFER` required on `agent_id` change) and reviewer resolution endpoint (`POST /api/v1/calls/{call_id}/reviews/resolve`).
2. **State Machines & Detection (`Section 4, 19`)**:
   - Upgraded `policies/policies.yaml` to `2026.12.04-v3` (`P01`/`P03`/`P07` v1.2.0); added phone/fax/mobile/telephone exclusions and `_extract_local_clause_and_prefix` in `engine.py`.
   - Upgraded `VerificationContext` (expiry, `permitted_actions`, `audit_generation`, invalid transition rejection) and `EscalationState` (trusted workflow events only).
   - Fixed `valid_finding_in_current` for multi-chunk streaming sentence detection.
3. **LLM Trust, Concurrency & Outbox (`Section 5–14`)**:
   - Split `evaluate_event` into lock-free Phase 1/2/3 with `audit_generation` optimistic guard; added `extract_contextual_window` (`ai_context_truncated`), verbatim `evidence_quote` check, and Llama Guard integration.
   - Standardized `AuditStatus.NON_COMPLIANT` and `ViolationStatus` (`INCONCLUSIVE`, `RESOLVED_COMPLIANT`, `RESOLVED_NON_COMPLIANT`).
   - Added `lease_token` to `outbox_events`, `AuditResultOutbox` atomic publishing, and jittered exponential backoff in `worker.py`.
4. **Ops, Migrations, Datasets & Benchmarks (`Section 16–18, 21–24`)**:
   - Added recursive PII/secret log redaction, `InMemoryRateLimiter` + production fail-closed checks, `/ready` Kafka `AdminClient.list_topics` + Redis probes, `validate_runtime_config()`, `StaticPool` `:memory:` SQLite initialization, and non-root `Dockerfile` + `docker-compose.prod.yml`.
   - Added Alembic `0003_security_hardening` (`JSONB` alignment, `workflow_events`, `audit_result_outbox`, `policy_bundles`).
   - Fixed dataset UTC normalization, separated `unmapped_labels`, added `evaluate_adapter_ground_truth`, and enforced benchmark threshold validation (`scripts/run_benchmark.py`).
   - Authored `REMEDIATION_REPORT.md`, `TEST_RESULTS.md`, `SECURITY_REVIEW.md`, and `MERGE_READINESS.md`.

## Hybrid Deterministic, Contextual AI & Safety Architecture (`feat/voiceguard-mandatory-contextual-ai`)
1. **Policy Registry & Redis Cache**:
   - Upgraded `policies/policies.yaml` to `2026.12.04-v4` (`P01`–`P07` at `2.0.0`, `approved_by_yubi: false`) with `category`, `detection_methods`, `contextual_requirements`, `safety_requirements`, `recommended_action`, `provenance_category`, and `effective_date`.
   - Added checksum-verified Redis policy bundle caching (`get_policy_bundle`, `set_policy_bundle`, `invalidate_policy_bundle`) and context caching in `redis_cache.py` + `registry.py`.
2. **Mandatory Contextual AI, Context Builder & Llama Guard**:
   - Added `context_builder.py` (`build_conversation_context`, `mask_pii_with_mapping`) with strict no-future-turn filtering, PII masking, and `redacted_spans`.
   - Extended `ollama_client.py` with `evaluate_context`, `classify_safety`, `LLAMA_GUARD_CATEGORY_MAP`, `check_ollama_readiness`, `BoundedSemaphore` concurrency (`OLLAMA_MAX_CONCURRENCY=4`), and `trust_env=False` for local Ollama reachability.
   - Added `AIReviewTask` (`0004_mandatory_ai` migration), `ai_worker.py` (`voiceguard.ai-review` consumer + Phase 1/2/3 `audit_generation` barrier + durable retries), and `evaluate_call_completion` (`POST /api/v1/calls/{call_id}/complete`).
3. **Frontend Dashboard, Dataset Hybrid Eval & Benchmarks**:
   - Built React + Vite + TypeScript reviewer & monitoring dashboard (`frontend/`) backed by paginated/masked endpoints (`GET /api/v1/calls`, `GET /api/v1/ai-reviews`, `GET /api/v1/monitoring/ollama`, `GET /api/v1/calls/{call_id}/audit`).
   - Added `evaluate_adapter_hybrid` in `datasets/evaluation.py` and 9 workload profiles + hardware/model metadata in `scripts/run_benchmark.py`.
   - Authored `AI_ARCHITECTURE.md`, `AI_INTEGRATION_REPORT.md`, `AI_TEST_RESULTS.md`, `AI_SECURITY_REVIEW.md`, `SCALABILITY_REPORT.md`, and updated `README.md` & `policies/POLICY_CATALOG.md`.
