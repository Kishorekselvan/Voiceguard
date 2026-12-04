"""Deterministic end-to-end demo runner submitting synthetic conversations through the live pipeline."""

import json
import os
import sys
import time
from pathlib import Path

import httpx

API_URL = os.getenv("VOICEGUARD_API_URL", "http://localhost:8000").rstrip("/")
SAMPLES_PATH = Path(os.getenv("DEMO_SAMPLES_PATH", "data/samples/synthetic_conversations.json"))


def wait_for_ready(client: httpx.Client, timeout_seconds: float = 60.0) -> None:
    deadline = time.time() + timeout_seconds
    while time.time() < deadline:
        try:
            resp = client.get("/ready")
            if resp.status_code == 200:
                return
        except httpx.HTTPError:
            pass
        time.sleep(1.0)
    raise RuntimeError(f"VoiceGuard API at {API_URL} did not become ready within {timeout_seconds}s")


def main() -> int:
    scenarios = json.loads(SAMPLES_PATH.read_text(encoding="utf-8"))
    total_events = sum(len(sc["events"]) for sc in scenarios)

    print("=" * 72)
    print("VoiceGuard Deterministic Compliance Audit Demo")
    print(f"API Target: {API_URL} | Scenarios: {len(scenarios)} | Events: {total_events}")
    print("=" * 72)

    with httpx.Client(base_url=API_URL, timeout=15.0, trust_env=False) as client:
        wait_for_ready(client)
        ready_info = client.get("/ready").json()
        print(
            f"[READY] Policy Bundle: {ready_info['policy_bundle_version']} "
            f"({ready_info['policy_count']} policies) | AI_ENABLED={ready_info['ai_enabled']}"
        )

        # Submit all synthetic events via the real ingestion endpoint
        t0 = time.perf_counter()
        for scenario in scenarios:
            for ev in scenario["events"]:
                resp = client.post("/api/v1/events", json=ev)
                resp.raise_for_status()
                ack = resp.json()
                print(
                    f"  [INGESTED] call={ack['call_id']} seq={ack['sequence_number']} "
                    f"event={ack['event_id']} duplicate={ack['duplicate']}"
                )

        # Wait for Kafka outbox + worker to process all events
        deadline = time.time() + 90.0
        expected_calls = {sc["events"][0]["call_id"]: sc for sc in scenarios}
        completed: dict[str, dict] = {}
        while time.time() < deadline and len(completed) < len(expected_calls):
            for call_id, sc in expected_calls.items():
                if call_id in completed:
                    continue
                r = client.get(f"/api/v1/calls/{call_id}/audit")
                if r.status_code == 200:
                    detail = r.json()
                    if len(detail["audit_runs"]) >= len(sc["events"]):
                        completed[call_id] = detail
            if len(completed) < len(expected_calls):
                time.sleep(0.5)

        elapsed = time.perf_counter() - t0
        if len(completed) < len(expected_calls):
            print(f"[ERROR] Timed out waiting for audits. Completed {len(completed)}/{len(expected_calls)}")
            return 1

        print("\n" + "-" * 72)
        print("AUDIT RESULTS SUMMARY")
        print("-" * 72)
        for sc in scenarios:
            call_id = sc["events"][0]["call_id"]
            detail = completed[call_id]
            call = detail["call"]
            print(
                f"Call: {call_id} | Scenario: {sc['scenario']}\n"
                f"  Status: {call['status']} (expected: {sc['expected_call_status']}) | "
                f"Last Seq: {call['last_processed_sequence']} | Policy Bundle: {call['active_policy_version']}"
            )
            if not detail["violations"]:
                print("  Findings: None (Compliant)")
            for v in detail["violations"]:
                print(
                    f"  - [{v['severity']}] {v['policy_id']} ({v['rule_id']}) status={v['status']} "
                    f"offsets=[{v['start_offset']}:{v['end_offset']}] evidence={v['evidence_text']!r}"
                )

        metrics = client.get("/api/v1/metrics").json()
        print("\n" + "-" * 72)
        print("PIPELINE METRICS")
        print("-" * 72)
        print(json.dumps(metrics, indent=2))
        print(f"Demo completed in {elapsed:.2f}s.")
        return 0


if __name__ == "__main__":
    sys.exit(main())
