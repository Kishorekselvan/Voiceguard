"""Run-isolated PostgreSQL metric collector for VoiceGuard benchmarks."""

import time
from typing import Any

import psycopg


def _safe_round(val: Any, digits: int = 2) -> float | None:
    if val is None:
        return None
    return round(float(val), digits)


def collect_run_db_metrics(db_dsn: str, benchmark_run_id: str) -> dict[str, Any]:
    """Collect run-scoped throughput, latency percentiles (P50/P90/P95/P99/Max), and DB state."""
    call_prefix = f"bench-{benchmark_run_id}-%"
    with psycopg.connect(db_dsn) as conn:
        with conn.cursor() as cur:
            t0 = time.perf_counter()
            cur.execute("SELECT 1")
            cur.fetchone()
            pg_probe_ms = round((time.perf_counter() - t0) * 1000.0, 3)

            # Active DB connections
            cur.execute(
                """
                SELECT COUNT(*),
                       COUNT(*) FILTER (WHERE state = 'active'),
                       COUNT(*) FILTER (WHERE wait_event_type = 'Lock')
                FROM pg_stat_activity
                WHERE datname = current_database()
                """
            )
            conn_row = cur.fetchone() or (0, 0, 0)

            # Run-scoped transcript event counts
            cur.execute(
                """
                SELECT
                    COUNT(DISTINCT call_id),
                    COUNT(*),
                    COUNT(*) FILTER (WHERE processing_status = 'PROCESSED'),
                    COUNT(*) FILTER (WHERE processing_status NOT IN ('PROCESSED', 'DLQ')),
                    COUNT(*) FILTER (WHERE processing_status = 'DLQ')
                FROM transcript_events
                WHERE call_id LIKE %s
                """,
                (call_prefix,),
            )
            ev_row = cur.fetchone() or (0, 0, 0, 0, 0)

            # Run-scoped outbox & failure counts
            cur.execute(
                """
                SELECT
                    COUNT(*) FILTER (WHERE status = 'PENDING'),
                    COUNT(*) FILTER (WHERE status = 'RETRY_PENDING'),
                    COUNT(*) FILTER (WHERE status = 'RECOVERABLE_FAILURE')
                FROM outbox_events
                WHERE partition_key LIKE %s
                """,
                (call_prefix,),
            )
            ob_row = cur.fetchone() or (0, 0, 0)

            cur.execute(
                "SELECT COUNT(*) FROM processing_failures WHERE call_id LIKE %s",
                (call_prefix,),
            )
            failures_count = int((cur.fetchone() or (0,))[0])

            # Run-scoped audit_runs latency percentiles (worker, queue wait, E2E)
            cur.execute(
                """
                SELECT
                    COUNT(*),
                    PERCENTILE_CONT(0.50) WITHIN GROUP (ORDER BY ar.latency_ms),
                    PERCENTILE_CONT(0.90) WITHIN GROUP (ORDER BY ar.latency_ms),
                    PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY ar.latency_ms),
                    PERCENTILE_CONT(0.99) WITHIN GROUP (ORDER BY ar.latency_ms),
                    MAX(ar.latency_ms),
                    PERCENTILE_CONT(0.50) WITHIN GROUP (
                        ORDER BY EXTRACT(EPOCH FROM (ar.started_at - te.received_at)) * 1000.0
                    ),
                    PERCENTILE_CONT(0.95) WITHIN GROUP (
                        ORDER BY EXTRACT(EPOCH FROM (ar.started_at - te.received_at)) * 1000.0
                    ),
                    PERCENTILE_CONT(0.50) WITHIN GROUP (
                        ORDER BY EXTRACT(EPOCH FROM (ar.completed_at - te.received_at)) * 1000.0
                    ),
                    PERCENTILE_CONT(0.90) WITHIN GROUP (
                        ORDER BY EXTRACT(EPOCH FROM (ar.completed_at - te.received_at)) * 1000.0
                    ),
                    PERCENTILE_CONT(0.95) WITHIN GROUP (
                        ORDER BY EXTRACT(EPOCH FROM (ar.completed_at - te.received_at)) * 1000.0
                    ),
                    PERCENTILE_CONT(0.99) WITHIN GROUP (
                        ORDER BY EXTRACT(EPOCH FROM (ar.completed_at - te.received_at)) * 1000.0
                    ),
                    MAX(EXTRACT(EPOCH FROM (ar.completed_at - te.received_at)) * 1000.0)
                FROM audit_runs ar
                JOIN transcript_events te ON te.event_id = ar.event_id
                WHERE te.call_id LIKE %s
                """,
                (call_prefix,),
            )
            lat_row = cur.fetchone() or (0,) + (None,) * 12

            # Run-scoped AI review task latencies
            cur.execute(
                """
                SELECT
                    COUNT(*),
                    COUNT(*) FILTER (WHERE status = 'COMPLETED'),
                    COUNT(*) FILTER (WHERE status IN ('INCONCLUSIVE', 'FAILED')),
                    COUNT(*) FILTER (WHERE status IN ('PENDING', 'QUEUED', 'RETRY_PENDING')),
                    COALESCE(SUM(retry_count), 0),
                    PERCENTILE_CONT(0.50) WITHIN GROUP (ORDER BY inference_latency_ms),
                    PERCENTILE_CONT(0.90) WITHIN GROUP (ORDER BY inference_latency_ms),
                    PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY inference_latency_ms),
                    PERCENTILE_CONT(0.99) WITHIN GROUP (ORDER BY inference_latency_ms),
                    MAX(inference_latency_ms)
                FROM ai_review_tasks
                WHERE call_id LIKE %s
                """,
                (call_prefix,),
            )
            ai_row = cur.fetchone() or (0, 0, 0, 0, 0, None, None, None, None, None)

            # Run-scoped outcome breakdown
            cur.execute(
                """
                SELECT final_status, COUNT(*)
                FROM audit_runs
                WHERE call_id LIKE %s
                GROUP BY final_status
                """,
                (call_prefix,),
            )
            outcome_counts = {str(k): int(v) for k, v in cur.fetchall()}

            # Run-scoped duplicate violation findings (NEVER includes historical runs)
            cur.execute(
                """
                SELECT COUNT(*) FROM (
                    SELECT call_id, event_id, policy_id, rule_id, start_offset, end_offset
                    FROM violations
                    WHERE call_id LIKE %s
                    GROUP BY call_id, event_id, policy_id, rule_id, start_offset, end_offset
                    HAVING COUNT(*) > 1
                ) dup
                """,
                (call_prefix,),
            )
            duplicate_findings = int((cur.fetchone() or (0,))[0])

    return {
        "pg_probe_ms": pg_probe_ms,
        "db_connections_total": int(conn_row[0]),
        "db_connections_active": int(conn_row[1]),
        "db_connections_lock_waiting": int(conn_row[2]),
        "calls_count": int(ev_row[0]),
        "unique_persisted_events": int(ev_row[1]),
        "events_processed": int(ev_row[2]),
        "events_pending": int(ev_row[3]),
        "events_dlq": int(ev_row[4]),
        "outbox_pending": int(ob_row[0]),
        "outbox_retry_pending": int(ob_row[1]),
        "outbox_failed": int(ob_row[2]),
        "processing_failures": failures_count,
        "audit_runs_count": int(lat_row[0]),
        "worker_latency_ms": {
            "p50": _safe_round(lat_row[1]),
            "p90": _safe_round(lat_row[2]),
            "p95": _safe_round(lat_row[3]),
            "p99": _safe_round(lat_row[4]),
            "max": _safe_round(lat_row[5]),
        },
        "queue_wait_ms": {
            "p50": _safe_round(lat_row[6]),
            "p95": _safe_round(lat_row[7]),
        },
        "e2e_latency_ms": {
            "p50": _safe_round(lat_row[8]),
            "p90": _safe_round(lat_row[9]),
            "p95": _safe_round(lat_row[10]),
            "p99": _safe_round(lat_row[11]),
            "max": _safe_round(lat_row[12]),
        },
        "ai_tasks": {
            "total": int(ai_row[0]),
            "completed": int(ai_row[1]),
            "inconclusive_or_failed": int(ai_row[2]),
            "pending": int(ai_row[3]),
            "retry_sum": int(ai_row[4]),
            "latency_ms": {
                "p50": _safe_round(ai_row[5]),
                "p90": _safe_round(ai_row[6]),
                "p95": _safe_round(ai_row[7]),
                "p99": _safe_round(ai_row[8]),
                "max": _safe_round(ai_row[9]),
            },
        },
        "outcome_breakdown": {
            "non_compliant": outcome_counts.get("NON_COMPLIANT", 0) + outcome_counts.get("VIOLATION_FOUND", 0),
            "compliant": outcome_counts.get("COMPLIANT", 0),
            "needs_review": outcome_counts.get("NEEDS_REVIEW", 0),
            "inconclusive": outcome_counts.get("INCONCLUSIVE", 0),
            "pending": outcome_counts.get("PENDING", 0),
        },
        "duplicate_findings": duplicate_findings,
    }


def compute_percentiles(samples_ms: list[float]) -> dict[str, float | None]:
    """Compute exact P50, P90, P95, P99, and Max from raw latency observations."""
    if not samples_ms:
        return {"p50": None, "p90": None, "p95": None, "p99": None, "max": None}
    ordered = sorted(float(x) for x in samples_ms)
    n = len(ordered)

    def _pct(p: float) -> float:
        if n == 1:
            return round(ordered[0], 2)
        pos = p * (n - 1)
        lo = int(pos)
        hi = min(lo + 1, n - 1)
        frac = pos - lo
        return round(ordered[lo] + frac * (ordered[hi] - ordered[lo]), 2)

    return {
        "p50": _pct(0.50),
        "p90": _pct(0.90),
        "p95": _pct(0.95),
        "p99": _pct(0.99),
        "max": round(ordered[-1], 2),
    }
