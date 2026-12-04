"""Database-backed operational metrics collector."""

from sqlalchemy import func, select
from sqlalchemy.orm import Session

from voiceguard.database.models import (
    AIReviewTask,
    AuditRun,
    Call,
    OutboxEvent,
    ProcessingFailure,
    TranscriptEvent,
    Violation,
)
from voiceguard.schemas.events import MetricsOut


def collect_metrics(session: Session) -> MetricsOut:
    """Aggregate live pipeline metrics directly from PostgreSQL."""
    total_calls = session.execute(select(func.count(Call.call_id))).scalar_one()
    total_events = session.execute(select(func.count(TranscriptEvent.id))).scalar_one()
    events_processed = session.execute(
        select(func.count(TranscriptEvent.id)).where(TranscriptEvent.processing_status == "PROCESSED")
    ).scalar_one()
    events_pending = session.execute(
        select(func.count(TranscriptEvent.id)).where(
            TranscriptEvent.processing_status.in_(["ACCEPTED", "PUBLISHED"])
        )
    ).scalar_one()
    events_dlq = session.execute(
        select(func.count(TranscriptEvent.id)).where(TranscriptEvent.processing_status == "DLQ")
    ).scalar_one()

    outbox_pending = session.execute(
        select(func.count(OutboxEvent.outbox_id)).where(OutboxEvent.status.in_(["PENDING", "PUBLISHING"]))
    ).scalar_one()
    outbox_retry_pending = session.execute(
        select(func.count(OutboxEvent.outbox_id)).where(OutboxEvent.status == "RETRY_PENDING")
    ).scalar_one()
    outbox_published = session.execute(
        select(func.count(OutboxEvent.outbox_id)).where(OutboxEvent.status == "PUBLISHED")
    ).scalar_one()
    outbox_failed = session.execute(
        select(func.count(OutboxEvent.outbox_id)).where(
            OutboxEvent.status.in_(["FAILED", "RECOVERABLE_FAILURE", "DEAD_LETTER"])
        )
    ).scalar_one()

    total_audit_runs = session.execute(select(func.count(AuditRun.audit_run_id))).scalar_one()
    total_violations = session.execute(select(func.count(Violation.violation_id))).scalar_one()
    confirmed_violations = session.execute(
        select(func.count(Violation.violation_id)).where(
            Violation.status.in_(["CONFIRMED", "RESOLVED_NON_COMPLIANT"])
        )
    ).scalar_one()
    needs_review_findings = session.execute(
        select(func.count(Violation.violation_id)).where(Violation.status == "NEEDS_REVIEW")
    ).scalar_one()
    processing_failures = session.execute(select(func.count(ProcessingFailure.failure_id))).scalar_one()

    status_rows = session.execute(select(Call.status, func.count(Call.call_id)).group_by(Call.status)).all()
    calls_by_status = {str(status): int(cnt) for status, cnt in status_rows}

    run_rows = session.execute(
        select(AuditRun.final_status, func.count(AuditRun.audit_run_id)).group_by(AuditRun.final_status)
    ).all()
    audit_runs_by_status = {str(status): int(cnt) for status, cnt in run_rows}

    ai_pending = session.execute(
        select(func.count(AIReviewTask.ai_task_id)).where(
            AIReviewTask.status.in_(["PENDING", "QUEUED", "RETRY_PENDING", "PROCESSING"])
        )
    ).scalar_one()
    ai_completed = session.execute(
        select(func.count(AIReviewTask.ai_task_id)).where(AIReviewTask.status == "COMPLETED")
    ).scalar_one()
    ai_failed = session.execute(
        select(func.count(AIReviewTask.ai_task_id)).where(AIReviewTask.status.in_(["INCONCLUSIVE", "FAILED"]))
    ).scalar_one()
    ai_avg_lat = session.execute(
        select(func.avg(AIReviewTask.inference_latency_ms)).where(AIReviewTask.inference_latency_ms.is_not(None))
    ).scalar_one()
    pol_rows = session.execute(
        select(Violation.policy_id, func.count(Violation.violation_id)).group_by(Violation.policy_id)
    ).all()
    policy_violation_counts = {str(pid): int(cnt) for pid, cnt in pol_rows}
    completion_pct = (
        round((int(events_processed) / int(total_events)) * 100.0, 2) if int(total_events) > 0 else 100.0
    )

    return MetricsOut(
        total_calls=int(total_calls),
        total_events=int(total_events),
        events_processed=int(events_processed),
        events_pending=int(events_pending),
        events_dlq=int(events_dlq),
        outbox_pending=int(outbox_pending),
        outbox_retry_pending=int(outbox_retry_pending),
        outbox_published=int(outbox_published),
        outbox_failed=int(outbox_failed),
        total_audit_runs=int(total_audit_runs),
        total_violations=int(total_violations),
        confirmed_violations=int(confirmed_violations),
        needs_review_findings=int(needs_review_findings),
        processing_failures=int(processing_failures),
        calls_by_status=calls_by_status,
        audit_runs_by_status=audit_runs_by_status,
        ai_pending_evaluations=int(ai_pending),
        ai_completed_evaluations=int(ai_completed),
        ai_failed_evaluations=int(ai_failed),
        ai_avg_latency_ms=round(float(ai_avg_lat or 0.0), 2),
        policy_violation_counts=policy_violation_counts,
        audit_completion_pct=completion_pct,
    )
