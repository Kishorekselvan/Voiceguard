"""FastAPI route definitions with auth protection, partial-success batching, workflow & readiness checks."""

from typing import Any

from confluent_kafka.admin import AdminClient
from fastapi import APIRouter, Body, Depends, HTTPException, Query, Request, status
from pydantic import ValidationError
from sqlalchemy import func, select
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session

from voiceguard.api.auth import require_ingest_auth, require_reviewer_auth, require_workflow_auth
from voiceguard.database.models import (
    AIReviewTask,
    AuditRun,
    Call,
    TranscriptEvent,
    Violation,
    WorkflowEvent,
)
from voiceguard.database.session import check_db_health
from voiceguard.evaluation.evaluator import evaluate_call_completion
from voiceguard.ingestion.batch_service import (
    BatchNotFoundError,
    BatchStateConflictError,
    add_single_batch_item,
    create_batch_job,
    finalize_batch_job,
    get_batch_status,
    list_batch_items,
    retry_failed_batch_items,
    stream_bulk_batch_items,
)
from voiceguard.ingestion.service import (
    AgentMismatchError,
    CallNotFoundError,
    DuplicateConflictError,
    InvalidWorkflowTransitionError,
    ingest_transcript_event,
    ingest_workflow_event,
    resolve_call_reviews,
)
from voiceguard.llm.ollama_client import check_ai_provider_readiness
from voiceguard.messaging.outbox_publisher import recover_outbox_events
from voiceguard.observability.logging import redact_sensitive_text
from voiceguard.observability.metrics import collect_metrics
from voiceguard.observability.redis_cache import RateLimiterUnavailableError
from voiceguard.policies.registry import load_bundle_with_cache
from voiceguard.schemas.events import (
    AIReviewTaskOut,
    AIStatus,
    AuditRunOut,
    AuditStatus,
    BatchBulkImportOut,
    BatchCreateOut,
    BatchIngestionResponse,
    BatchItemAddOut,
    BatchItemResult,
    BatchRetryOut,
    BatchStatusOut,
    CallAuditDetailOut,
    CallSummaryOut,
    DetectionMethod,
    MaskedTranscriptTurnOut,
    MetricsOut,
    PaginatedBatchItemsOut,
    PaginatedCallsOut,
    PoliciesResponseOut,
    PolicySummaryOut,
    ReviewResolutionIn,
    Speaker,
    TranscriptEventAck,
    TranscriptEventBatchIn,
    TranscriptEventIn,
    ViolationOut,
    ViolationSeverity,
    ViolationStatus,
    WorkflowEventAck,
    WorkflowEventIn,
)

router = APIRouter()


def get_db(request: Request):
    session_factory = request.app.state.session_factory
    session: Session = session_factory()
    try:
        yield session
    finally:
        session.close()


def _check_kafka_health(bootstrap_servers: str, timeout_seconds: float) -> bool:
    admin = AdminClient({"bootstrap.servers": bootstrap_servers})
    meta = admin.list_topics(timeout=timeout_seconds)
    return len(meta.brokers) > 0


def _enforce_rate_limit(request: Request) -> None:
    redis_cache = getattr(request.app.state, "redis_cache", None)
    if redis_cache is not None:
        client_host = request.client.host if request.client else "unknown"
        try:
            allowed = redis_cache.allow_request(client_host)
        except RateLimiterUnavailableError as exc:
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail=str(exc),
            ) from exc
        if not allowed:
            raise HTTPException(
                status_code=status.HTTP_429_TOO_MANY_REQUESTS,
                detail="Rate limit exceeded",
            )


@router.get("/health", tags=["system"])
def health() -> dict[str, str]:
    """Lightweight liveness probe (no external dependency checks)."""
    return {"status": "ok", "service": "VoiceGuard"}


@router.get("/ready", tags=["system"])
def ready(request: Request, db: Session = Depends(get_db)) -> dict[str, object]:
    """Readiness probe verifying PostgreSQL, Policy Registry, Kafka (when enabled), and required Redis."""
    try:
        db_ok = check_db_health(db)
    except Exception as exc:  # noqa: BLE001
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail=f"Database not ready: {exc}",
        ) from exc

    bundle = getattr(request.app.state, "policy_bundle", None)
    if bundle is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Policy registry not loaded",
        )

    settings = request.app.state.settings
    kafka_status = "disabled"
    if settings.kafka_enabled:
        try:
            kafka_ok = _check_kafka_health(
                settings.kafka_bootstrap_servers, settings.kafka_healthcheck_timeout_seconds
            )
            if not kafka_ok:
                raise RuntimeError("No Kafka brokers available")
            kafka_status = "ok"
        except Exception as exc:  # noqa: BLE001
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail=f"Kafka broker not ready: {exc}",
            ) from exc

    redis_cache = getattr(request.app.state, "redis_cache", None)
    redis_connected = redis_cache.ping() if redis_cache else False
    redis_required = bool(settings.redis_required or settings.app_env.strip().lower() == "production")
    if redis_required and not redis_connected:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Required Redis dependency not ready",
        )

    return {
        "status": "ready",
        "database": "ok" if db_ok else "error",
        "kafka": kafka_status,
        "policy_bundle_version": bundle.bundle_version,
        "policy_count": len(bundle.policies),
        "kafka_enabled": settings.kafka_enabled,
        "ai_enabled": settings.ai_enabled,
        "ai_required": settings.ai_required,
        "ai_provider": settings.ai_provider,
        "auth_enabled": settings.auth_enabled,
        "redis_connected": redis_connected,
    }


@router.post(
    "/api/v1/events",
    response_model=TranscriptEventAck,
    status_code=status.HTTP_202_ACCEPTED,
    tags=["ingestion"],
)
def ingest_event(
    payload: TranscriptEventIn,
    request: Request,
    db: Session = Depends(get_db),
    _role: str = Depends(require_ingest_auth),
) -> TranscriptEventAck:
    _enforce_rate_limit(request)
    settings = request.app.state.settings
    try:
        result = ingest_transcript_event(db, payload, settings)
        return result.ack
    except DuplicateConflictError as exc:
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(exc)) from exc
    except AgentMismatchError as exc:
        raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail=str(exc)) from exc


@router.post(
    "/api/v1/events/batch",
    response_model=BatchIngestionResponse,
    status_code=status.HTTP_202_ACCEPTED,
    tags=["ingestion"],
)
def ingest_events_batch(
    batch: TranscriptEventBatchIn,
    request: Request,
    db: Session = Depends(get_db),
    _role: str = Depends(require_ingest_auth),
) -> BatchIngestionResponse:
    """Partial-success batch ingestion: each item is validated and committed independently."""
    _enforce_rate_limit(request)
    settings = request.app.state.settings
    results: list[BatchItemResult] = []
    accepted = 0
    duplicates = 0
    rejected = 0

    for idx, raw_item in enumerate(batch.events):
        raw_ev_id = (
            str(raw_item.get("event_id")) if isinstance(raw_item, dict) and "event_id" in raw_item else None
        )
        raw_call_id = (
            str(raw_item.get("call_id")) if isinstance(raw_item, dict) and "call_id" in raw_item else None
        )
        try:
            validated = TranscriptEventIn.model_validate(raw_item)
        except ValidationError as exc:
            rejected += 1
            results.append(
                BatchItemResult(
                    index=idx,
                    event_id=raw_ev_id,
                    call_id=raw_call_id,
                    status="REJECTED",
                    error=str(exc.errors()[0].get("msg", "Validation error")),
                )
            )
            continue

        try:
            res = ingest_transcript_event(db, validated, settings)
            if res.ack.duplicate:
                duplicates += 1
                item_status = "DUPLICATE"
            else:
                accepted += 1
                item_status = "ACCEPTED"
            results.append(
                BatchItemResult(
                    index=idx,
                    event_id=res.ack.event_id,
                    call_id=res.ack.call_id,
                    sequence_number=res.ack.sequence_number,
                    status=item_status,
                    duplicate=res.ack.duplicate,
                    outbox_id=res.ack.outbox_id,
                )
            )
        except (DuplicateConflictError, AgentMismatchError) as exc:
            rejected += 1
            results.append(
                BatchItemResult(
                    index=idx,
                    event_id=validated.event_id,
                    call_id=validated.call_id,
                    sequence_number=validated.sequence_number,
                    status="REJECTED",
                    error=str(exc),
                )
            )
        except SQLAlchemyError as exc:
            db.rollback()
            rejected += 1
            results.append(
                BatchItemResult(
                    index=idx,
                    event_id=validated.event_id,
                    call_id=validated.call_id,
                    sequence_number=validated.sequence_number,
                    status="REJECTED",
                    error=f"Database error: {type(exc).__name__}",
                )
            )

    return BatchIngestionResponse(
        total=len(batch.events),
        accepted=accepted,
        duplicates=duplicates,
        rejected=rejected,
        results=results,
    )


@router.post(
    "/api/v1/calls/{call_id}/workflow-events",
    response_model=WorkflowEventAck,
    status_code=status.HTTP_202_ACCEPTED,
    tags=["workflow"],
)
def submit_workflow_event(
    call_id: str,
    payload: WorkflowEventIn,
    request: Request,
    db: Session = Depends(get_db),
    role: str = Depends(require_workflow_auth),
) -> WorkflowEventAck:
    _enforce_rate_limit(request)
    authenticated_payload = payload.model_copy(
        update={
            "actor_id": f"{role}:{payload.actor_id}",
            "provenance": f"authenticated:{role}",
        }
    )
    try:
        return ingest_workflow_event(db, call_id, authenticated_payload, actor_role=role)
    except CallNotFoundError as exc:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc)) from exc
    except (DuplicateConflictError, InvalidWorkflowTransitionError) as exc:
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(exc)) from exc


@router.post("/api/v1/calls/{call_id}/reviews/resolve", tags=["audits"])
def resolve_reviews(
    call_id: str,
    payload: ReviewResolutionIn,
    db: Session = Depends(get_db),
    role: str = Depends(require_reviewer_auth),
) -> dict[str, object]:
    try:
        return resolve_call_reviews(db, call_id, payload, actor_id=role)
    except CallNotFoundError as exc:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc)) from exc
    except InvalidWorkflowTransitionError as exc:
        raise HTTPException(status_code=status.HTTP_422_UNPROCESSABLE_ENTITY, detail=str(exc)) from exc


def _build_call_summary(db: Session, call: Call) -> CallSummaryOut:
    event_count = db.execute(
        select(func.count(TranscriptEvent.id)).where(TranscriptEvent.call_id == call.call_id)
    ).scalar_one()
    violation_count = db.execute(
        select(func.count(Violation.violation_id)).where(Violation.call_id == call.call_id)
    ).scalar_one()
    return CallSummaryOut(
        call_id=call.call_id,
        agent_id=call.agent_id,
        status=AuditStatus(call.status),
        last_processed_sequence=call.last_processed_sequence,
        active_policy_version=call.active_policy_version,
        event_count=int(event_count),
        violation_count=int(violation_count),
        created_at=call.created_at,
        updated_at=call.updated_at,
    )


@router.post("/api/v1/calls/{call_id}/complete", tags=["workflow"])
def complete_call_audit(
    call_id: str,
    request: Request,
    db: Session = Depends(get_db),
    _role: str = Depends(require_workflow_auth),
) -> dict[str, object]:
    """Trigger explicit conversation-level validation upon call completion."""
    _enforce_rate_limit(request)
    try:
        bundle = load_bundle_with_cache(
            db,
            request.app.state.policy_bundle.bundle_version,
            redis_cache=getattr(request.app.state, "redis_cache", None),
        )
        return evaluate_call_completion(db, call_id, bundle, request.app.state.settings)
    except ValueError as exc:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc)) from exc


@router.get("/api/v1/calls", response_model=PaginatedCallsOut, tags=["audits"])
def list_calls(
    call_status: AuditStatus | None = Query(default=None, alias="status"),
    limit: int = Query(default=25, ge=1, le=100),
    offset: int = Query(default=0, ge=0),
    db: Session = Depends(get_db),
    _role: str = Depends(require_reviewer_auth),
) -> PaginatedCallsOut:
    """Paginated call list for the reviewer dashboard."""
    base_stmt = select(Call)
    count_stmt = select(func.count(Call.call_id))
    if call_status is not None:
        base_stmt = base_stmt.where(Call.status == call_status.value)
        count_stmt = count_stmt.where(Call.status == call_status.value)
    total = int(db.execute(count_stmt).scalar_one())
    calls = (
        db.execute(base_stmt.order_by(Call.updated_at.desc()).offset(offset).limit(limit)).scalars().all()
    )
    return PaginatedCallsOut(
        total=total,
        limit=limit,
        offset=offset,
        items=[_build_call_summary(db, c) for c in calls],
    )


@router.get("/api/v1/ai-reviews", response_model=list[AIReviewTaskOut], tags=["monitoring"])
def list_ai_reviews(
    call_id: str | None = None,
    task_status: str | None = Query(default=None, alias="status"),
    limit: int = Query(default=50, ge=1, le=200),
    offset: int = Query(default=0, ge=0),
    db: Session = Depends(get_db),
    _role: str = Depends(require_reviewer_auth),
) -> list[AIReviewTaskOut]:
    """Paginated AI review tasks for reviewer inspection and queue monitoring."""
    stmt = select(AIReviewTask).order_by(AIReviewTask.created_at.desc())
    if call_id:
        stmt = stmt.where(AIReviewTask.call_id == call_id)
    if task_status:
        stmt = stmt.where(AIReviewTask.status == task_status)
    rows = db.execute(stmt.offset(offset).limit(limit)).scalars().all()
    return [
        AIReviewTaskOut(
            ai_task_id=t.ai_task_id,
            call_id=t.call_id,
            audit_run_id=t.audit_run_id,
            event_id=t.event_id,
            policy_bundle_version=t.policy_bundle_version,
            policy_ids=t.policy_ids,
            review_purpose=t.review_purpose,
            status=t.status,
            model_name=t.model_name,
            prompt_version=t.prompt_version,
            contextual_verdict=t.contextual_verdict,
            confidence=t.confidence,
            evidence_references=t.evidence_references,
            safety_classification=t.safety_classification,
            inference_latency_ms=t.inference_latency_ms,
            retry_count=t.retry_count,
            error_message=t.error_message,
            created_at=t.created_at,
            completed_at=t.completed_at,
        )
        for t in rows
    ]


@router.get("/api/v1/monitoring/ai", tags=["monitoring"])
def get_ai_monitoring(
    request: Request,
    db: Session = Depends(get_db),
    _role: str = Depends(require_reviewer_auth),
) -> dict[str, object]:
    """Check AI provider connectivity, configured models, and task queue metrics for monitoring."""
    readiness = check_ai_provider_readiness(request.app.state.settings)
    metrics = collect_metrics(db)
    readiness.update(
        {
            "ai_enabled": request.app.state.settings.ai_enabled,
            "ai_required": request.app.state.settings.ai_required,
            "pending_ai_tasks": metrics.ai_pending_evaluations,
            "completed_ai_tasks": metrics.ai_completed_evaluations,
            "failed_ai_tasks": metrics.ai_failed_evaluations,
            "avg_latency_ms": metrics.ai_avg_latency_ms,
        }
    )
    return readiness


@router.get("/api/v1/monitoring/ollama", tags=["monitoring"])
def get_ollama_monitoring(
    request: Request,
    db: Session = Depends(get_db),
    _role: str = Depends(require_reviewer_auth),
) -> dict[str, object]:
    """Backward-compatible alias for /api/v1/monitoring/ai."""
    return get_ai_monitoring(request=request, db=db, _role=_role)


@router.get("/api/v1/calls/{call_id}", response_model=CallSummaryOut, tags=["audits"])
def get_call(
    call_id: str,
    db: Session = Depends(get_db),
    _role: str = Depends(require_reviewer_auth),
) -> CallSummaryOut:
    call = db.get(Call, call_id)
    if call is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=f"Call '{call_id}' not found")
    return _build_call_summary(db, call)


@router.get("/api/v1/calls/{call_id}/audit", response_model=CallAuditDetailOut, tags=["audits"])
def get_call_audit(
    call_id: str,
    db: Session = Depends(get_db),
    _role: str = Depends(require_reviewer_auth),
) -> CallAuditDetailOut:
    call = db.get(Call, call_id)
    if call is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=f"Call '{call_id}' not found")

    runs = (
        db.execute(select(AuditRun).where(AuditRun.call_id == call_id).order_by(AuditRun.started_at.asc()))
        .scalars()
        .all()
    )
    violations = (
        db.execute(select(Violation).where(Violation.call_id == call_id).order_by(Violation.event_timestamp.asc()))
        .scalars()
        .all()
    )

    turns = (
        db.execute(
            select(TranscriptEvent)
            .where(TranscriptEvent.call_id == call_id)
            .order_by(TranscriptEvent.sequence_number.asc())
        )
        .scalars()
        .all()
    )
    ai_tasks = (
        db.execute(
            select(AIReviewTask).where(AIReviewTask.call_id == call_id).order_by(AIReviewTask.created_at.asc())
        )
        .scalars()
        .all()
    )
    rev_events = (
        db.execute(
            select(WorkflowEvent)
            .where(WorkflowEvent.call_id == call_id, WorkflowEvent.event_type == "REVIEW_RESOLUTION")
            .order_by(WorkflowEvent.occurred_at.asc())
        )
        .scalars()
        .all()
    )

    return CallAuditDetailOut(
        call=_build_call_summary(db, call),
        audit_runs=[
            AuditRunOut(
                audit_run_id=r.audit_run_id,
                call_id=r.call_id,
                event_id=r.event_id,
                policy_bundle_version=r.policy_bundle_version,
                policy_versions_snapshot=r.policy_versions_snapshot,
                deterministic_status=AuditStatus(r.deterministic_status),
                ai_status=AIStatus(r.ai_status),
                ai_model=r.ai_model,
                ai_prompt_version=r.ai_prompt_version,
                ai_guard_status=r.ai_guard_status,
                ai_context_truncated=r.ai_context_truncated,
                final_status=AuditStatus(r.final_status),
                latency_ms=r.latency_ms,
                started_at=r.started_at,
                completed_at=r.completed_at,
            )
            for r in runs
        ],
        violations=[
            ViolationOut(
                violation_id=v.violation_id,
                audit_run_id=v.audit_run_id,
                policy_id=v.policy_id,
                policy_version=v.policy_version,
                rule_id=v.rule_id,
                call_id=v.call_id,
                event_id=v.event_id,
                severity=ViolationSeverity(v.severity),
                status=ViolationStatus(v.status),
                detection_method=DetectionMethod(v.detection_method),
                speaker=Speaker(v.speaker),
                evidence_text=redact_sensitive_text(v.evidence_text),
                start_offset=v.start_offset,
                end_offset=v.end_offset,
                event_timestamp=v.event_timestamp,
                rationale=v.rationale,
                created_at=v.created_at,
            )
            for v in violations
        ],
        timeline=[
            MaskedTranscriptTurnOut(
                event_id=t.event_id,
                sequence_number=t.sequence_number,
                speaker=Speaker(t.speaker),
                masked_text=redact_sensitive_text(t.text),
                timestamp=t.event_timestamp,
            )
            for t in turns
        ],
        ai_reviews=[
            AIReviewTaskOut(
                ai_task_id=t.ai_task_id,
                call_id=t.call_id,
                audit_run_id=t.audit_run_id,
                event_id=t.event_id,
                policy_bundle_version=t.policy_bundle_version,
                policy_ids=t.policy_ids,
                review_purpose=t.review_purpose,
                status=t.status,
                model_name=t.model_name,
                prompt_version=t.prompt_version,
                contextual_verdict=t.contextual_verdict,
                confidence=t.confidence,
                evidence_references=t.evidence_references,
                safety_classification=t.safety_classification,
                inference_latency_ms=t.inference_latency_ms,
                retry_count=t.retry_count,
                error_message=t.error_message,
                created_at=t.created_at,
                completed_at=t.completed_at,
            )
            for t in ai_tasks
        ],
        review_history=[dict(rw.payload or {}) for rw in rev_events],
    )


@router.get("/api/v1/violations", response_model=list[ViolationOut], tags=["audits"])
def list_violations(
    call_id: str | None = None,
    policy_id: str | None = None,
    severity: ViolationSeverity | None = None,
    finding_status: ViolationStatus | None = Query(default=None, alias="status"),
    limit: int = Query(default=100, ge=1, le=500),
    offset: int = Query(default=0, ge=0),
    db: Session = Depends(get_db),
    _role: str = Depends(require_reviewer_auth),
) -> list[ViolationOut]:
    stmt = select(Violation).order_by(Violation.created_at.desc())
    if call_id:
        stmt = stmt.where(Violation.call_id == call_id)
    if policy_id:
        stmt = stmt.where(Violation.policy_id == policy_id)
    if severity:
        stmt = stmt.where(Violation.severity == severity.value)
    if finding_status:
        stmt = stmt.where(Violation.status == finding_status.value)

    rows = db.execute(stmt.offset(offset).limit(limit)).scalars().all()
    return [
        ViolationOut(
            violation_id=v.violation_id,
            audit_run_id=v.audit_run_id,
            policy_id=v.policy_id,
            policy_version=v.policy_version,
            rule_id=v.rule_id,
            call_id=v.call_id,
            event_id=v.event_id,
            severity=ViolationSeverity(v.severity),
            status=ViolationStatus(v.status),
            detection_method=DetectionMethod(v.detection_method),
            speaker=Speaker(v.speaker),
            evidence_text=v.evidence_text,
            start_offset=v.start_offset,
            end_offset=v.end_offset,
            event_timestamp=v.event_timestamp,
            rationale=v.rationale,
            created_at=v.created_at,
        )
        for v in rows
    ]


@router.get("/api/v1/policies", response_model=PoliciesResponseOut, tags=["policies"])
def list_policies(
    request: Request,
    _role: str = Depends(require_reviewer_auth),
) -> PoliciesResponseOut:
    redis_cache = getattr(request.app.state, "redis_cache", None)
    bundle = request.app.state.policy_bundle
    cache_key = f"vg:policies:{bundle.bundle_version}"
    if redis_cache is not None and redis_cache.enabled:
        cached = redis_cache.get_json(cache_key)
        if cached is not None:
            return PoliciesResponseOut.model_validate(cached)

    response = PoliciesResponseOut(
        bundle_version=bundle.bundle_version,
        provenance=bundle.provenance,
        policies=[
            PolicySummaryOut(
                policy_id=p.policy_id,
                name=p.name,
                description=p.description,
                severity=p.severity,
                applicable_speaker=p.applicable_speaker,
                detection_method=p.detection_method,
                version=p.version,
                source_provenance=p.source_provenance,
                enabled=p.enabled,
                approved_by_yubi=p.approved_by_yubi,
                rule_count=len(p.rules),
            )
            for p in bundle.policies
        ],
    )
    if redis_cache is not None and redis_cache.enabled:
        redis_cache.set_json(
            cache_key,
            response.model_dump(mode="json"),
            request.app.state.settings.policy_cache_ttl_seconds,
        )
    return response


@router.get("/api/v1/metrics", response_model=MetricsOut, tags=["observability"])
def get_metrics(
    db: Session = Depends(get_db),
    _role: str = Depends(require_reviewer_auth),
) -> MetricsOut:
    return collect_metrics(db)


@router.post("/api/v1/admin/outbox/recover", tags=["admin"])
def recover_outbox(
    include_dead_letter: bool = False,
    db: Session = Depends(get_db),
    _role: str = Depends(require_reviewer_auth),
) -> dict[str, int]:
    recovered = recover_outbox_events(db, include_dead_letter=include_dead_letter)
    return {"recovered_outbox_events": recovered}


@router.post(
    "/api/v1/batches",
    response_model=BatchCreateOut,
    status_code=status.HTTP_201_CREATED,
    tags=["batches"],
)
def create_batch(
    request: Request,
    source_type: str = Query(default="API", max_length=32),
    db: Session = Depends(get_db),
    role: str = Depends(require_ingest_auth),
) -> BatchCreateOut:
    _enforce_rate_limit(request)
    return create_batch_job(db, created_by=role, source_type=source_type)


@router.post(
    "/api/v1/batches/{batch_id}/items",
    response_model=BatchItemAddOut,
    status_code=status.HTTP_202_ACCEPTED,
    tags=["batches"],
)
def add_batch_item(
    batch_id: str,
    request: Request,
    payload: dict[str, Any] = Body(...),
    db: Session = Depends(get_db),
    _role: str = Depends(require_ingest_auth),
) -> BatchItemAddOut:
    _enforce_rate_limit(request)
    try:
        return add_single_batch_item(db, batch_id, payload)
    except BatchNotFoundError as exc:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc)) from exc
    except BatchStateConflictError as exc:
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(exc)) from exc


@router.post(
    "/api/v1/batches/{batch_id}/items:bulk",
    response_model=BatchBulkImportOut,
    status_code=status.HTTP_202_ACCEPTED,
    tags=["batches"],
)
async def bulk_import_batch_items(
    batch_id: str,
    request: Request,
    db: Session = Depends(get_db),
    _role: str = Depends(require_ingest_auth),
) -> BatchBulkImportOut:
    _enforce_rate_limit(request)
    settings = request.app.state.settings
    try:
        return await stream_bulk_batch_items(db, batch_id, request.stream(), settings)
    except BatchNotFoundError as exc:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc)) from exc
    except BatchStateConflictError as exc:
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(exc)) from exc


@router.post(
    "/api/v1/batches/{batch_id}/finalize",
    response_model=BatchStatusOut,
    status_code=status.HTTP_202_ACCEPTED,
    tags=["batches"],
)
def finalize_batch(
    batch_id: str,
    request: Request,
    db: Session = Depends(get_db),
    _role: str = Depends(require_ingest_auth),
) -> BatchStatusOut:
    _enforce_rate_limit(request)
    try:
        return finalize_batch_job(db, batch_id)
    except BatchNotFoundError as exc:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc)) from exc
    except BatchStateConflictError as exc:
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(exc)) from exc


@router.get(
    "/api/v1/batches/{batch_id}",
    response_model=BatchStatusOut,
    tags=["batches"],
)
def get_batch(
    batch_id: str,
    db: Session = Depends(get_db),
    _role: str = Depends(require_ingest_auth),
) -> BatchStatusOut:
    try:
        return get_batch_status(db, batch_id)
    except BatchNotFoundError as exc:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc)) from exc


@router.get(
    "/api/v1/batches/{batch_id}/items",
    response_model=PaginatedBatchItemsOut,
    tags=["batches"],
)
def get_batch_items(
    batch_id: str,
    after_index: int = Query(default=0, ge=0),
    limit: int = Query(default=50, ge=1, le=200),
    item_status: str | None = Query(default=None, alias="status"),
    call_id: str | None = Query(default=None),
    db: Session = Depends(get_db),
    _role: str = Depends(require_ingest_auth),
) -> PaginatedBatchItemsOut:
    try:
        return list_batch_items(
            db,
            batch_id,
            after_index=after_index,
            limit=limit,
            status_filter=item_status,
            call_id=call_id,
        )
    except BatchNotFoundError as exc:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc)) from exc


@router.post(
    "/api/v1/batches/{batch_id}/retry",
    response_model=BatchRetryOut,
    status_code=status.HTTP_202_ACCEPTED,
    tags=["batches"],
)
def retry_batch(
    batch_id: str,
    request: Request,
    db: Session = Depends(get_db),
    _role: str = Depends(require_ingest_auth),
) -> BatchRetryOut:
    _enforce_rate_limit(request)
    try:
        return retry_failed_batch_items(db, batch_id)
    except BatchNotFoundError as exc:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc)) from exc
