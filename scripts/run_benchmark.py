"""Automated benchmark orchestration separating audited outcomes from DLQ/failures and sanitizing reports."""

import argparse
import csv
import json
import os
import platform
import subprocess
import sys
import time
from datetime import UTC, datetime
from pathlib import Path

import httpx
import psutil
import psycopg

API_URL = os.getenv("VOICEGUARD_API_URL", "http://127.0.0.1:8000").rstrip("/")
DB_DSN = os.getenv(
    "VOICEGUARD_BENCH_DB_URL",
    "postgresql://voiceguard:voiceguard@127.0.0.1:5432/voiceguard",
)
REVIEWER_TOKEN = os.getenv("VOICEGUARD_REVIEWER_TOKEN", os.getenv("API_REVIEWER_TOKEN", "dev-reviewer-token"))
REPORT_DIR = Path("benchmarks/reports")

PROFILES: dict[str, list[tuple[int, int, str, str]]] = {
    "smoke": [(10, 5, "15s", "stage1_smoke")],
    "sustained": [(30, 15, "25s", "stage2_sustained")],
    "burst": [(60, 30, "20s", "stage3_burst")],
    "deterministic_baseline": [(10, 5, "15s", "deterministic_baseline")],
    "mandatory_ai": [(10, 5, "15s", "mandatory_ai")],
    "safety_classification": [(10, 5, "15s", "safety_classification")],
    "combined_hybrid": [(20, 10, "20s", "combined_hybrid")],
    "model_unavailable": [(10, 5, "10s", "model_unavailable")],
    "retry_recovery": [(10, 5, "15s", "retry_recovery")],
    "duplicate_events": [(15, 5, "15s", "duplicate_events")],
    "conversation_completion": [(10, 5, "15s", "conversation_completion")],
    "all": [
        (10, 5, "15s", "stage1_smoke"),
        (30, 15, "25s", "stage2_sustained"),
        (60, 30, "20s", "stage3_burst"),
    ],
}


def _query_db_stage_stats(since_ts: datetime) -> dict[str, object]:
    """Measure PostgreSQL latency, E2E P50/P95/P99 latencies, outcome breakdown, and duplicate findings."""
    with psycopg.connect(DB_DSN) as conn:
        with conn.cursor() as cur:
            t0 = time.perf_counter()
            cur.execute("SELECT 1")
            cur.fetchone()
            pg_probe_ms = round((time.perf_counter() - t0) * 1000.0, 3)

            cur.execute(
                """
                SELECT
                    COUNT(*),
                    COALESCE(PERCENTILE_CONT(0.50) WITHIN GROUP (ORDER BY ar.latency_ms), 0),
                    COALESCE(PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY ar.latency_ms), 0),
                    COALESCE(PERCENTILE_CONT(0.50) WITHIN GROUP (
                        ORDER BY EXTRACT(EPOCH FROM (ar.completed_at - te.received_at)) * 1000.0
                    ), 0),
                    COALESCE(PERCENTILE_CONT(0.95) WITHIN GROUP (
                        ORDER BY EXTRACT(EPOCH FROM (ar.completed_at - te.received_at)) * 1000.0
                    ), 0),
                    COALESCE(PERCENTILE_CONT(0.99) WITHIN GROUP (
                        ORDER BY EXTRACT(EPOCH FROM (ar.completed_at - te.received_at)) * 1000.0
                    ), 0)
                FROM audit_runs ar
                JOIN transcript_events te ON te.event_id = ar.event_id
                WHERE ar.completed_at >= %s
                """,
                (since_ts,),
            )
            row = cur.fetchone()

            cur.execute(
                """
                SELECT final_status, COUNT(*)
                FROM audit_runs
                WHERE completed_at >= %s
                GROUP BY final_status
                """,
                (since_ts,),
            )
            outcome_counts = {str(k): int(v) for k, v in cur.fetchall()}

            cur.execute(
                """
                SELECT COUNT(*) FROM (
                    SELECT call_id, event_id, policy_id, rule_id, start_offset, end_offset
                    FROM violations
                    GROUP BY call_id, event_id, policy_id, rule_id, start_offset, end_offset
                    HAVING COUNT(*) > 1
                ) dup
                """
            )
            duplicate_findings = int(cur.fetchone()[0])

            return {
                "pg_probe_ms": pg_probe_ms,
                "audit_worker_p50_ms": round(float(row[1]), 2),
                "audit_worker_p95_ms": round(float(row[2]), 2),
                "e2e_audit_p50_ms": round(float(row[3]), 2),
                "e2e_audit_p95_ms": round(float(row[4]), 2),
                "e2e_audit_p99_ms": round(float(row[5]), 2),
                "outcome_breakdown": {
                    "non_compliant": outcome_counts.get("NON_COMPLIANT", 0)
                    + outcome_counts.get("VIOLATION_FOUND", 0),
                    "compliant": outcome_counts.get("COMPLIANT", 0),
                    "needs_review": outcome_counts.get("NEEDS_REVIEW", 0),
                    "inconclusive": outcome_counts.get("INCONCLUSIVE", 0),
                },
                "duplicate_findings": duplicate_findings,
            }


def _query_kafka_consumer_lag() -> int | None:
    """Inspect Kafka consumer group lag using the running kafka container."""
    cmd = [
        "docker",
        "compose",
        "exec",
        "-T",
        "kafka",
        "/opt/kafka/bin/kafka-consumer-groups.sh",
        "--bootstrap-server",
        "localhost:19092",
        "--describe",
        "--group",
        "voiceguard-audit-workers",
    ]
    proc = subprocess.run(cmd, capture_output=True, text=True, check=False)
    if proc.returncode != 0:
        return None
    total_lag = 0
    for line in proc.stdout.splitlines():
        parts = line.split()
        if len(parts) >= 6 and parts[5].isdigit():
            total_lag += int(parts[5])
    return total_lag


def run_benchmark_stage(
    users: int,
    spawn_rate: int,
    run_time: str,
    prefix: str,
) -> dict[str, object]:
    """Run headless Locust stage and collect PostgreSQL + Kafka + Locust latency/throughput metrics."""
    REPORT_DIR.mkdir(parents=True, exist_ok=True)
    csv_prefix = REPORT_DIR / prefix
    headers = {"Authorization": f"Bearer {REVIEWER_TOKEN}"} if REVIEWER_TOKEN else {}

    with httpx.Client(base_url=API_URL, timeout=10.0, trust_env=False, headers=headers) as client:
        before_metrics = client.get("/api/v1/metrics").json()

    env = os.environ.copy()
    env["NO_PROXY"] = "localhost,127.0.0.1"
    env["no_proxy"] = "localhost,127.0.0.1"

    stage_start_utc = datetime.now(UTC)
    t_start = time.perf_counter()
    psutil.cpu_percent(interval=None)

    cmd = [
        sys.executable,
        "-m",
        "locust",
        "-f",
        "benchmarks/locustfile.py",
        "--headless",
        "-u",
        str(users),
        "-r",
        str(spawn_rate),
        "-t",
        run_time,
        "--host",
        API_URL,
        "--csv",
        str(csv_prefix),
        "--only-summary",
    ]
    proc = subprocess.run(cmd, env=env, capture_output=True, text=True, check=False)
    duration_s = time.perf_counter() - t_start
    host_cpu_pct = round(psutil.cpu_percent(interval=0.1), 1)
    host_mem = psutil.virtual_memory()

    drain_deadline = time.time() + 60.0
    after_metrics: dict[str, object] = {}
    with httpx.Client(base_url=API_URL, timeout=10.0, trust_env=False, headers=headers) as client:
        while time.time() < drain_deadline:
            after_metrics = client.get("/api/v1/metrics").json()
            if (
                after_metrics["events_pending"] == 0
                and after_metrics["outbox_pending"] == 0
                and after_metrics.get("outbox_retry_pending", 0) == 0
            ):
                break
            time.sleep(0.5)

    stats_csv = Path(f"{csv_prefix}_stats.csv")
    agg_row: dict[str, str] = {}
    dup_row: dict[str, str] = {}
    ingest_row: dict[str, str] = {}
    if stats_csv.exists():
        with stats_csv.open("r", encoding="utf-8") as fh:
            for row in csv.DictReader(fh):
                name = row.get("Name", "")
                if name == "Aggregated":
                    agg_row = row
                elif name == "/api/v1/events [duplicate]":
                    dup_row = row
                elif name == "/api/v1/events":
                    ingest_row = row

    delta_unique_events = int(after_metrics.get("total_events", 0)) - int(before_metrics.get("total_events", 0))
    delta_audited = int(after_metrics.get("events_processed", 0)) - int(before_metrics.get("events_processed", 0))
    delta_dlq = int(after_metrics.get("events_dlq", 0)) - int(before_metrics.get("events_dlq", 0))
    delta_outbox_failed = int(after_metrics.get("outbox_failed", 0)) - int(before_metrics.get("outbox_failed", 0))
    delta_retry_pending = int(after_metrics.get("outbox_retry_pending", 0)) - int(
        before_metrics.get("outbox_retry_pending", 0)
    )
    delta_failures = int(after_metrics.get("processing_failures", 0)) - int(
        before_metrics.get("processing_failures", 0)
    )

    # DLQ events are explicitly excluded from successfully audited events!
    successfully_audited_pct = (
        round((delta_audited / delta_unique_events) * 100.0, 2) if delta_unique_events > 0 else 100.0
    )

    db_stats = _query_db_stage_stats(stage_start_utc)
    kafka_lag_after_drain = _query_kafka_consumer_lag()

    total_reqs = int(agg_row.get("Request Count", 0) or 0)
    total_http_fails = int(agg_row.get("Failure Count", 0) or 0)
    ingest_reqs = int(ingest_row.get("Request Count", 0) or 0)
    dup_reqs = int(dup_row.get("Request Count", 0) or 0)
    total_submitted_events = ingest_reqs + dup_reqs

    sanitized_cmd = (
        f"python -m locust -f benchmarks/locustfile.py --headless "
        f"-u {users} -r {spawn_rate} -t {run_time} --host {API_URL} --only-summary"
    )

    return {
        "stage": prefix,
        "command": sanitized_cmd,
        "users": users,
        "spawn_rate": spawn_rate,
        "run_time": run_time,
        "wall_duration_s": round(duration_s, 2),
        "locust_exit_code": proc.returncode,
        "locust_requests": total_reqs,
        "rejected_or_http_failed_requests": total_http_fails,
        "http_failure_rate_pct": round((total_http_fails / max(total_reqs, 1)) * 100.0, 3),
        "total_submitted_events": total_submitted_events,
        "accepted_events": ingest_reqs,
        "duplicate_deliveries": dup_reqs,
        "unique_persisted_events": delta_unique_events,
        "successfully_audited_events": delta_audited,
        "retry_pending_events": delta_retry_pending,
        "dead_lettered_events": delta_dlq,
        "outbox_failed_events": delta_outbox_failed,
        "processing_retries_or_failures": delta_failures,
        "successfully_audited_pct": successfully_audited_pct,
        "api_rps": round(float(agg_row.get("Requests/s", 0.0) or 0.0), 2),
        "api_p50_ms": float(agg_row.get("50%", 0.0) or 0.0),
        "api_p95_ms": float(agg_row.get("95%", 0.0) or 0.0),
        "api_p99_ms": float(agg_row.get("99%", 0.0) or 0.0),
        "ingest_write_p50_ms": float(ingest_row.get("50%", 0.0) or 0.0),
        "ingest_write_p95_ms": float(ingest_row.get("95%", 0.0) or 0.0),
        "effective_events_per_sec": round(delta_audited / max(duration_s, 0.01), 2),
        "kafka_consumer_lag_after_drain": kafka_lag_after_drain,
        "host_cpu_percent": host_cpu_pct,
        "host_ram_used_mb": round(host_mem.used / (1024 * 1024), 1),
        **db_stats,
    }


def write_markdown_report(report: dict[str, object], md_path: Path) -> None:
    """Render readable Markdown benchmark summary without machine-identifying paths."""
    stages = report["stages"]
    machine = report["machine"]
    lines = [
        "# VoiceGuard Benchmark Report",
        "",
        f"- **Timestamp (UTC)**: `{report['timestamp_utc']}`",
        (
            f"- **OS / Python / CPUs**: `{machine['os']}` | Python `{machine['python']}` | "
            f"`{machine['cpu_count_logical']}` logical CPUs"
        ),
        (
            "- **Modelled Targets (Not Measured Yubi Traffic)**: "
            "~116 events/s steady state (100,000 calls/day), ~1,160 events/s 10x burst"
        ),
        "",
        (
            "| Stage | Users | API RPS | HTTP Fail % | API P50/P95/P99 (ms) | Unique Events | "
            "Audited (excl. DLQ) | DLQ | E2E P50/P95/P99 (ms) | Eff. ev/s | Lag |"
        ),
        "|---|---:|---:|---:|---|---:|---:|---:|---|---:|---:|",
    ]
    for st in stages:  # type: ignore[attr-defined]
        audited_str = f"{st['successfully_audited_events']} ({st['successfully_audited_pct']}%)"
        lines.append(
            f"| `{st['stage']}` | {st['users']} | {st['api_rps']} | {st['http_failure_rate_pct']}% | "
            f"{st['api_p50_ms']} / {st['api_p95_ms']} / {st['api_p99_ms']} | {st['unique_persisted_events']} | "
            f"{audited_str} | {st['dead_lettered_events']} | "
            f"{st['e2e_audit_p50_ms']} / {st['e2e_audit_p95_ms']} / {st['e2e_audit_p99_ms']} | "
            f"{st['effective_events_per_sec']} | {st['kafka_consumer_lag_after_drain']} |"
        )
    lines.append("")
    lines.append("## Outcome Breakdown by Stage")
    lines.append("")
    lines.append("| Stage | Non-Compliant | Compliant | Needs Review | Inconclusive | Duplicate Findings |")
    lines.append("|---|---:|---:|---:|---:|---:|")
    for st in stages:  # type: ignore[attr-defined]
        ob = st["outcome_breakdown"]
        lines.append(
            f"| `{st['stage']}` | {ob['non_compliant']} | {ob['compliant']} | "
            f"{ob['needs_review']} | {ob['inconclusive']} | {st['duplicate_findings']} |"
        )
    md_path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def validate_benchmark_thresholds(
    stages: list[dict[str, object]],
    max_http_failure_pct: float = 0.0,
    max_dlq: int = 0,
    max_outbox_failed: int = 0,
    min_audited_pct: float = 100.0,
    max_kafka_lag: int = 0,
    max_duplicate_findings: int = 0,
    max_processing_failures: int = 0,
) -> list[str]:
    """Enforce configurable benchmark HTTP, DLQ, outbox, lag, duplicate, failure, and completion thresholds."""
    failures: list[str] = []
    for st in stages:
        name = str(st["stage"])
        if int(st["locust_exit_code"]) != 0:  # type: ignore[arg-type]
            failures.append(f"[{name}] Locust exited with non-zero code {st['locust_exit_code']}")
        if float(st["http_failure_rate_pct"]) > max_http_failure_pct:  # type: ignore[arg-type]
            failures.append(
                f"[{name}] HTTP failure rate {st['http_failure_rate_pct']}% > max {max_http_failure_pct}%"
            )
        if int(st["dead_lettered_events"]) > max_dlq:  # type: ignore[arg-type]
            failures.append(f"[{name}] DLQ count {st['dead_lettered_events']} > max {max_dlq}")
        if int(st["outbox_failed_events"]) > max_outbox_failed:  # type: ignore[arg-type]
            failures.append(f"[{name}] Outbox failed count {st['outbox_failed_events']} > max {max_outbox_failed}")
        if float(st["successfully_audited_pct"]) < min_audited_pct:  # type: ignore[arg-type]
            failures.append(
                f"[{name}] Audited completion {st['successfully_audited_pct']}% < min {min_audited_pct}%"
            )
        if int(st.get("kafka_consumer_lag_after_drain", 0)) > max_kafka_lag:  # type: ignore[arg-type]
            failures.append(
                f"[{name}] Kafka consumer lag {st.get('kafka_consumer_lag_after_drain')} > max {max_kafka_lag}"
            )
        if int(st.get("duplicate_findings", 0)) > max_duplicate_findings:  # type: ignore[arg-type]
            failures.append(
                f"[{name}] Duplicate findings {st.get('duplicate_findings')} > max {max_duplicate_findings}"
            )
        if int(st.get("processing_retries_or_failures", 0)) > max_processing_failures:  # type: ignore[arg-type]
            failures.append(
                f"[{name}] Processing retries/failures {st.get('processing_retries_or_failures')} "
                f"> max {max_processing_failures}"
            )
    return failures


def main() -> int:
    parser = argparse.ArgumentParser(description="Run VoiceGuard Locust benchmark profiles")
    parser.add_argument("--profile", choices=sorted(PROFILES.keys()), default="all")
    parser.add_argument("--max-http-failure-pct", type=float, default=0.0)
    parser.add_argument("--max-dlq", type=int, default=0)
    parser.add_argument("--max-outbox-failed", type=int, default=0)
    parser.add_argument("--min-audited-pct", type=float, default=100.0)
    args = parser.parse_args()

    results = []
    for users, spawn_rate, run_time, prefix in PROFILES[args.profile]:
        print(f"Running benchmark {prefix}: users={users}, spawn={spawn_rate}, duration={run_time}...")
        res = run_benchmark_stage(users, spawn_rate, run_time, prefix)
        results.append(res)
        print(json.dumps(res, indent=2))

    failures = validate_benchmark_thresholds(
        results,
        max_http_failure_pct=args.max_http_failure_pct,
        max_dlq=args.max_dlq,
        max_outbox_failed=args.max_outbox_failed,
        min_audited_pct=args.min_audited_pct,
    )
    report = {
        "timestamp_utc": datetime.now(UTC).isoformat(),
        "api_url": API_URL,
        "status": "FAILED" if failures else "PASSED",
        "failures": failures,
        "modelled_assumptions": {
            "daily_calls_assumed": 100000,
            "steady_state_events_per_sec": 116,
            "burst_10x_events_per_sec": 1160,
            "note": "Illustrative workload assumptions only, not measured Yubi traffic.",
        },
        "machine": {
            "os": f"{platform.system()} {platform.release()}",
            "python": platform.python_version(),
            "cpu_count_logical": os.cpu_count(),
            "ram_total_mb": round(psutil.virtual_memory().total / (1024 * 1024), 1),
            "ai_provider": os.getenv("AI_PROVIDER", "groq"),
            "groq_context_model": os.getenv("GROQ_CONTEXT_MODEL", "openai/gpt-oss-20b"),
            "groq_guard_model": os.getenv("GROQ_GUARD_MODEL", "openai/gpt-oss-safeguard-20b"),
            "worker_count": int(os.getenv("VOICEGUARD_WORKER_COUNT", "1")),
            "kafka_partition_count": int(os.getenv("VOICEGUARD_KAFKA_PARTITIONS", "3")),
            "workload_profile": args.profile,
        },
        "stages": results,
    }
    json_path = REPORT_DIR / "latest_benchmark.json"
    md_path = REPORT_DIR / "latest_benchmark.md"
    json_path.write_text(json.dumps(report, indent=2), encoding="utf-8")
    write_markdown_report(report, md_path)
    print(f"Saved sanitized benchmark reports to {json_path} and {md_path}")
    if failures:
        print("BENCHMARK THRESHOLD FAILURES:")
        for f in failures:
            print(f"  * {f}")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
