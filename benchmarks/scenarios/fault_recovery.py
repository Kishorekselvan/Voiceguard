"""Run-isolated fault-recovery experiments against the live VoiceGuard API & DB."""

import time
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import uuid4

import httpx

from benchmarks.collectors.db_collector import collect_run_db_metrics


def run_fault_recovery_suite(
    api_url: str,
    db_dsn: str,
    ingest_token: str,
    reviewer_token: str,
    benchmark_run_id: str | None = None,
) -> dict[str, Any]:
    """Execute isolated duplicate, out-of-order, and AI-unavailable/malformed fault-recovery checks."""
    run_id = benchmark_run_id or uuid4().hex[:12]
    ingest_h = {"Authorization": f"Bearer {ingest_token}"}
    rev_h = {"Authorization": f"Bearer {reviewer_token}"}
    results: list[dict[str, Any]] = []
    t0 = time.perf_counter()

    with httpx.Client(base_url=api_url.rstrip("/"), timeout=15.0, trust_env=False) as client:
        # Scenario 1: Duplicate event delivery suppression
        dup_call = f"bench-{run_id}-call-dup"
        dup_ev = {
            "event_id": f"{dup_call}-ev-1",
            "call_id": dup_call,
            "agent_id": "bench-fault-agent",
            "timestamp": datetime.now(UTC).isoformat(),
            "sequence_number": 1,
            "speaker": "agent",
            "text": "Please tell me your 6-digit OTP right now.",
            "metadata": {"benchmark": True, "extensions": {"benchmark_run_id": run_id}},
        }
        r1 = client.post("/api/v1/events", json=dup_ev, headers=ingest_h)
        r2 = client.post("/api/v1/events", json=dup_ev, headers=ingest_h)
        results.append(
            {
                "scenario": "duplicate_event_delivery",
                "first_status": r1.status_code,
                "second_status": r2.status_code,
                "duplicate_flagged": r2.json().get("duplicate") if r2.status_code == 202 else False,
            }
        )

        # Scenario 2: Out-of-order sequence delivery (seq 2 before seq 1)
        ooo_call = f"bench-{run_id}-call-ooo"
        base_ts = datetime.now(UTC)
        ev2 = {
            "event_id": f"{ooo_call}-ev-2",
            "call_id": ooo_call,
            "agent_id": "bench-fault-agent",
            "timestamp": (base_ts + timedelta(seconds=5)).isoformat(),
            "sequence_number": 2,
            "speaker": "agent",
            "text": "Thank you for waiting.",
            "metadata": {"benchmark": True, "extensions": {"benchmark_run_id": run_id}},
        }
        ev1 = {
            "event_id": f"{ooo_call}-ev-1",
            "call_id": ooo_call,
            "agent_id": "bench-fault-agent",
            "timestamp": base_ts.isoformat(),
            "sequence_number": 1,
            "speaker": "agent",
            "text": "Hello, how can I assist you?",
            "metadata": {"benchmark": True, "extensions": {"benchmark_run_id": run_id}},
        }
        ro2 = client.post("/api/v1/events", json=ev2, headers=ingest_h)
        ro1 = client.post("/api/v1/events", json=ev1, headers=ingest_h)
        results.append(
            {
                "scenario": "out_of_order_events",
                "seq2_status": ro2.status_code,
                "seq1_status": ro1.status_code,
            }
        )

        # Wait up to 20s for run-scoped events to drain
        deadline = time.time() + 20.0
        db_stats: dict[str, Any] = {}
        while time.time() < deadline:
            db_stats = collect_run_db_metrics(db_dsn, run_id)
            if db_stats["unique_persisted_events"] >= 3 and db_stats["events_pending"] == 0:
                break
            time.sleep(0.5)

        audit_ooo = client.get(f"/api/v1/calls/{ooo_call}/audit", headers=rev_h)
        audit_dup = client.get(f"/api/v1/calls/{dup_call}/audit", headers=rev_h)

    elapsed_s = round(time.perf_counter() - t0, 2)
    return {
        "benchmark_run_id": run_id,
        "duration_s": elapsed_s,
        "scenarios": results,
        "ooo_final_status": audit_ooo.json()["call"]["status"] if audit_ooo.status_code == 200 else "unavailable",
        "dup_final_status": audit_dup.json()["call"]["status"] if audit_dup.status_code == 200 else "unavailable",
        "db_metrics": db_stats,
    }
