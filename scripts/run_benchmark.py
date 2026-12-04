"""Automated benchmark orchestration capturing API, Kafka, and PostgreSQL metrics."""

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
import psycopg

API_URL = os.getenv("VOICEGUARD_API_URL", "http://localhost:8000").rstrip("/")
DB_DSN = os.getenv(
    "VOICEGUARD_BENCH_DB_URL",
    "postgresql://voiceguard:voiceguard@localhost:5432/voiceguard",
)
REPORT_DIR = Path("benchmarks/reports")


def _query_db_latency_stats(since_ts: datetime) -> dict[str, float]:
    """Measure PostgreSQL write probe latency and end-to-end audit latencies from audit_runs."""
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
                    ), 0)
                FROM audit_runs ar
                JOIN transcript_events te ON te.event_id = ar.event_id
                WHERE ar.completed_at >= %s
                """,
                (since_ts,),
            )
            row = cur.fetchone()
            return {
                "pg_probe_ms": pg_probe_ms,
                "audit_worker_p50_ms": round(float(row[1]), 2),
                "audit_worker_p95_ms": round(float(row[2]), 2),
                "e2e_audit_p50_ms": round(float(row[3]), 2),
                "e2e_audit_p95_ms": round(float(row[4]), 2),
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

    with httpx.Client(base_url=API_URL, timeout=10.0, trust_env=False) as client:
        before_metrics = client.get("/api/v1/metrics").json()

    env = os.environ.copy()
    env["NO_PROXY"] = "localhost,127.0.0.1"
    env["no_proxy"] = "localhost,127.0.0.1"

    stage_start_utc = datetime.now(UTC)
    t_start = time.perf_counter()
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

    drain_deadline = time.time() + 20.0
    after_metrics: dict[str, object] = {}
    with httpx.Client(base_url=API_URL, timeout=10.0, trust_env=False) as client:
        while time.time() < drain_deadline:
            after_metrics = client.get("/api/v1/metrics").json()
            if after_metrics["events_pending"] == 0 and after_metrics["outbox_pending"] == 0:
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

    delta_events = int(after_metrics.get("total_events", 0)) - int(before_metrics.get("total_events", 0))
    delta_processed = int(after_metrics.get("events_processed", 0)) - int(
        before_metrics.get("events_processed", 0)
    )
    delta_dlq = int(after_metrics.get("events_dlq", 0)) - int(before_metrics.get("events_dlq", 0))
    delta_failures = int(after_metrics.get("processing_failures", 0)) - int(
        before_metrics.get("processing_failures", 0)
    )
    terminal_pct = round(((delta_processed + delta_dlq) / delta_events) * 100.0, 2) if delta_events > 0 else 100.0

    db_stats = _query_db_latency_stats(stage_start_utc)
    kafka_lag_after_drain = _query_kafka_consumer_lag()
    total_reqs = int(agg_row.get("Request Count", 0) or 0)
    total_fails = int(agg_row.get("Failure Count", 0) or 0)

    return {
        "stage": prefix,
        "command": " ".join(cmd),
        "users": users,
        "spawn_rate": spawn_rate,
        "run_time": run_time,
        "wall_duration_s": round(duration_s, 2),
        "locust_exit_code": proc.returncode,
        "locust_requests": total_reqs,
        "locust_failures": total_fails,
        "http_failure_rate_pct": round((total_fails / max(total_reqs, 1)) * 100.0, 3),
        "api_rps": round(float(agg_row.get("Requests/s", 0.0) or 0.0), 2),
        "api_p50_ms": float(agg_row.get("50%", 0.0) or 0.0),
        "api_p95_ms": float(agg_row.get("95%", 0.0) or 0.0),
        "api_p99_ms": float(agg_row.get("99%", 0.0) or 0.0),
        "ingest_write_p50_ms": float(ingest_row.get("50%", 0.0) or 0.0),
        "ingest_write_p95_ms": float(ingest_row.get("95%", 0.0) or 0.0),
        "duplicate_requests_suppressed": int(dup_row.get("Request Count", 0) or 0),
        "new_unique_events_persisted": delta_events,
        "events_processed": delta_processed,
        "events_dlq": delta_dlq,
        "processing_retries_or_failures": delta_failures,
        "terminal_completion_pct": terminal_pct,
        "effective_events_per_sec": round(delta_processed / max(duration_s, 0.01), 2),
        "kafka_consumer_lag_after_drain": kafka_lag_after_drain,
        **db_stats,
    }


def main() -> None:
    stages = [
        (10, 5, "15s", "stage1_small"),
        (30, 15, "20s", "stage2_medium"),
        (60, 30, "20s", "stage3_burst"),
    ]
    results = []
    for users, spawn_rate, run_time, prefix in stages:
        print(f"Running benchmark {prefix}: users={users}, spawn={spawn_rate}, duration={run_time}...")
        res = run_benchmark_stage(users, spawn_rate, run_time, prefix)
        results.append(res)
        print(json.dumps(res, indent=2))

    report = {
        "timestamp_utc": datetime.now(UTC).isoformat(),
        "api_url": API_URL,
        "machine": {
            "platform": platform.platform(),
            "python": platform.python_version(),
            "cpu_count_logical": os.cpu_count(),
        },
        "stages": results,
    }
    out_path = REPORT_DIR / "latest_benchmark.json"
    out_path.write_text(json.dumps(report, indent=2), encoding="utf-8")
    print(f"Saved benchmark report to {out_path}")


if __name__ == "__main__":
    main()
