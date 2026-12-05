"""Assertion-validated deterministic demo runner through the live FastAPI -> Kafka -> Postgres pipeline."""

import json
import os
import sys
import time
from pathlib import Path
from typing import Any

import httpx

from voiceguard.observability.logging import redact_sensitive_text

API_URL = os.getenv("VOICEGUARD_API_URL", "http://127.0.0.1:8000").rstrip("/")
SAMPLES_PATH = Path(os.getenv("DEMO_SAMPLES_PATH", "data/samples/synthetic_conversations.json"))
RAW_BATCH_PATH = Path(os.getenv("DEMO_RAW_BATCH_PATH", "data/samples/insure_dial_raw_sample.ndjson"))
RAW_BATCH_LIMIT = int(os.getenv("DEMO_RAW_BATCH_LIMIT", "500"))
INGEST_TOKEN = os.getenv("VOICEGUARD_INGEST_TOKEN", os.getenv("API_INGEST_TOKEN", "dev-ingest-token"))
REVIEWER_TOKEN = os.getenv("VOICEGUARD_REVIEWER_TOKEN", os.getenv("API_REVIEWER_TOKEN", "dev-reviewer-token"))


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


def validate_demo_results(
    scenarios: list[dict[str, Any]],
    completed: dict[str, dict[str, Any]],
    *,
    require_live_ai: bool = False,
    monitoring_ai: dict[str, Any] | None = None,
    ai_reviews: list[dict[str, Any]] | None = None,
    expected_context_model: str = "llama3.2:3b",
    expected_guard_model: str = "llama-guard3:1b",
    metrics: dict[str, Any] | None = None,
) -> list[str]:
    """Validate actual audit outputs against expected statuses, policies, evidence, and invariants."""
    failures: list[str] = []

    for sc in scenarios:
        scenario_name = sc["scenario"]
        events = sc["events"]
        call_id = events[0]["call_id"]
        if call_id not in completed:
            failures.append(f"[{scenario_name}] Missing audit detail for call '{call_id}'.")
            continue

        detail = completed[call_id]
        call = detail["call"]
        runs = detail["audit_runs"]
        violations = detail["violations"]
        events_by_id = {ev["event_id"]: ev for ev in events}

        # 1. Expected call status
        if call["status"] != sc["expected_call_status"]:
            failures.append(
                f"[{scenario_name}] Expected call status '{sc['expected_call_status']}', got '{call['status']}'."
            )

        # 2. Sequence completion & audit run lifecycle
        expected_max_seq = max(int(ev["sequence_number"]) for ev in events)
        if call["last_processed_sequence"] != expected_max_seq:
            failures.append(
                f"[{scenario_name}] Expected last_processed_sequence={expected_max_seq}, "
                f"got {call['last_processed_sequence']}."
            )
        if len(runs) != len(events):
            failures.append(f"[{scenario_name}] Expected {len(events)} audit_runs, got {len(runs)}.")
        for r in runs:
            if r.get("final_status") not in ("COMPLIANT", "NON_COMPLIANT", "NEEDS_REVIEW", "INCONCLUSIVE"):
                failures.append(
                    f"[{scenario_name}] Event {r.get('event_id')} did not reach terminal status: "
                    f"{r.get('final_status')!r}"
                )

        if call_id == "call-demo-review-005" and not require_live_ai:
            if call["status"] != "NEEDS_REVIEW":
                failures.append(
                    f"[{scenario_name}] Expected call-demo-review-005 to remain NEEDS_REVIEW when AI is "
                    f"optional, got {call['status']!r}."
                )

        # 3. No duplicate findings
        seen_keys: set[tuple[str, str, int, int]] = set()
        for v in violations:
            key = (v["event_id"], v["rule_id"], int(v["start_offset"]), int(v["end_offset"]))
            if key in seen_keys:
                failures.append(f"[{scenario_name}] Duplicate violation detected: {key}")
            seen_keys.add(key)

            # 4. Exact evidence offsets & speaker attribution
            src_ev = events_by_id.get(v["event_id"])
            if src_ev is None:
                failures.append(f"[{scenario_name}] Violation references unknown event_id '{v['event_id']}'.")
                continue
            if v["speaker"] != src_ev["speaker"]:
                failures.append(
                    f"[{scenario_name}] Speaker mismatch on {v['policy_id']}: "
                    f"expected '{src_ev['speaker']}', got '{v['speaker']}'."
                )
            start_off, end_off = int(v["start_offset"]), int(v["end_offset"])
            if start_off < 0 or end_off <= start_off or end_off > len(src_ev["text"]):
                failures.append(f"[{scenario_name}] Invalid evidence offsets [{start_off}:{end_off}].")
            else:
                raw_slice = src_ev["text"][start_off:end_off]
                normalized_slice = redact_sensitive_text(raw_slice)
                if v["evidence_text"] not in (raw_slice, normalized_slice):
                    failures.append(
                        f"[{scenario_name}] Evidence mismatch: slice={raw_slice!r} "
                        f"(normalized={normalized_slice!r}) != evidence={v['evidence_text']!r}"
                    )

        # 5. No unexpected CRITICAL findings on COMPLIANT or NEEDS_REVIEW scenarios
        if sc["expected_call_status"] in ("COMPLIANT", "NEEDS_REVIEW"):
            crit = [v for v in violations if v["severity"] == "CRITICAL"]
            if crit:
                failures.append(
                    f"[{scenario_name}] Unexpected CRITICAL violations in "
                    f"{sc['expected_call_status']} call: {crit}"
                )

        # 6. Expected violation assertions
        for exp in sc.get("expected_violations", []):
            exp_sub = exp["evidence_substring"].lower()
            redacted_exp_sub = redact_sensitive_text(exp["evidence_substring"]).lower()
            matched = [
                v
                for v in violations
                if v["policy_id"] == exp["policy_id"]
                and v["severity"] == exp["severity"]
                and v["status"] == exp["status"]
                and v["speaker"] == exp["speaker"]
                and (
                    exp_sub in v["evidence_text"].lower()
                    or redacted_exp_sub in v["evidence_text"].lower()
                )
            ]
            if not matched:
                failures.append(
                    f"[{scenario_name}] Missing expected violation {exp}; actual violations={violations}"
                )

        if sc["expected_call_status"] == "COMPLIANT" and violations:
            failures.append(f"[{scenario_name}] Expected zero violations for COMPLIANT call, got {violations}")

    if metrics is not None and int(metrics.get("events_dlq", 0)) != 0:
        failures.append(f"[DLQ] Expected 0 DLQ events, got {metrics.get('events_dlq')}.")

    if require_live_ai:
        if not monitoring_ai:
            failures.append("[LIVE_AI] Missing /api/v1/monitoring/ai status payload.")
        else:
            if monitoring_ai.get("provider") not in ("openai_compatible", "ollama"):
                failures.append(
                    "[LIVE_AI] Expected provider in ('openai_compatible', 'ollama'), "
                    f"got {monitoring_ai.get('provider')!r}."
                )
            if not monitoring_ai.get("reachable") or not monitoring_ai.get("api_key_configured"):
                failures.append(f"[LIVE_AI] Groq provider not reachable/configured: {monitoring_ai}")
            if monitoring_ai.get("context_model") != expected_context_model:
                failures.append(
                    f"[LIVE_AI] Expected context_model={expected_context_model!r}, "
                    f"got {monitoring_ai.get('context_model')!r}."
                )
            if monitoring_ai.get("guard_model") != expected_guard_model:
                failures.append(
                    f"[LIVE_AI] Expected guard_model={expected_guard_model!r}, "
                    f"got {monitoring_ai.get('guard_model')!r}."
                )
            if not monitoring_ai.get("context_model_available") or not monitoring_ai.get("guard_model_available"):
                failures.append("[LIVE_AI] Configured Groq contextual or safety model not available.")

        all_runs = [run for detail in completed.values() for run in detail.get("audit_runs", [])]
        live_context_runs = [
            r
            for r in all_runs
            if r.get("ai_model") == expected_context_model
            and r.get("ai_status") in ("VIOLATION_SUSPECTED", "NEEDS_REVIEW", "SAFE")
            and "replay" not in str(r.get("ai_model", "")).lower()
            and "mock" not in str(r.get("ai_model", "")).lower()
        ]
        if not live_context_runs:
            failures.append(
                f"[LIVE_AI] No live contextual inference completed with model={expected_context_model!r}."
            )
        live_guard_runs = [r for r in all_runs if r.get("ai_guard_status") in ("SAFE", "UNSAFE")]
        if not live_guard_runs:
            failures.append("[LIVE_AI] No live safety classification completed (SAFE/UNSAFE).")
        if ai_reviews:
            for rev in ai_reviews:
                if rev.get("status") != "COMPLETED":
                    failures.append(
                        f"[LIVE_AI] AIReviewTask {rev.get('ai_task_id')} "
                        f"status={rev.get('status')!r} != 'COMPLETED'."
                    )
                if rev.get("model_name") != expected_context_model:
                    failures.append(
                        f"[LIVE_AI] AIReviewTask {rev.get('ai_task_id')} model={rev.get('model_name')!r}."
                    )

    return failures


def run_raw_dataset_batch(
    client: httpx.Client,
    ingest_headers: dict[str, str],
    batch_path: Path,
    limit: int,
) -> list[str]:
    """Stream a bounded (or unlimited when limit=0) slice of raw dataset turns through the durable batch API."""
    if limit < 0 or not batch_path.exists():
        return []

    lines: list[str] = []
    with batch_path.open("r", encoding="utf-8") as fh:
        for raw_line in fh:
            stripped = raw_line.strip()
            if not stripped:
                continue
            lines.append(stripped)
            if limit > 0 and len(lines) >= limit:
                break
    if not lines:
        return []

    create_resp = client.post("/api/v1/batches?source_type=DATASET_RAW", headers=ingest_headers)
    create_resp.raise_for_status()
    batch_id = create_resp.json()["batch_id"]

    ndjson_payload = ("\n".join(lines) + "\n").encode("utf-8")
    bulk_headers = {**ingest_headers, "Content-Type": "application/x-ndjson"}
    bulk_resp = client.post(
        f"/api/v1/batches/{batch_id}/items:bulk",
        content=ndjson_payload,
        headers=bulk_headers,
    )
    bulk_resp.raise_for_status()
    bulk_info = bulk_resp.json()

    fin_resp = client.post(f"/api/v1/batches/{batch_id}/finalize", headers=ingest_headers)
    fin_resp.raise_for_status()

    deadline = time.time() + 90.0
    batch_status: dict[str, Any] = {}
    while time.time() < deadline:
        st_resp = client.get(f"/api/v1/batches/{batch_id}", headers=ingest_headers)
        st_resp.raise_for_status()
        batch_status = st_resp.json()
        if batch_status.get("status") in ("COMPLETED", "COMPLETED_WITH_ERRORS", "FAILED"):
            break
        time.sleep(0.5)

    page_resp = client.get(f"/api/v1/batches/{batch_id}/items?limit=50&offset=0", headers=ingest_headers)
    page_resp.raise_for_status()
    page_items = page_resp.json()

    print("\n" + "-" * 72)
    print("RAW DATASET BATCH INGESTION (datasets/raw/insure_dial sample)")
    print("-" * 72)
    print(
        f"Batch: {batch_id} | Source: {batch_path} | Lines Submitted: {len(lines)} "
        f"| Validated: {bulk_info.get('validated')} | Duplicates: {bulk_info.get('duplicates')} "
        f"| Rejected: {bulk_info.get('rejected')}\n"
        f"  Status: {batch_status.get('status')} | Total: {batch_status.get('total_received')} "
        f"| Accepted: {batch_status.get('accepted_count')} | Duplicates: {batch_status.get('duplicate_count')} "
        f"| Failed: {batch_status.get('failed_count')} | Rejected: {batch_status.get('rejected_count')} "
        f"| Page1 Items: {len(page_items)}"
    )

    batch_failures: list[str] = []
    if batch_status.get("status") != "COMPLETED":
        batch_failures.append(
            f"[RAW_BATCH] Expected batch status='COMPLETED', got {batch_status.get('status')!r}."
        )
    if int(batch_status.get("failed_count", 0)) != 0 or int(batch_status.get("rejected_count", 0)) != 0:
        batch_failures.append(
            f"[RAW_BATCH] Expected failed_count=0 and rejected_count=0, got "
            f"failed={batch_status.get('failed_count')}, rejected={batch_status.get('rejected_count')}."
        )
    return batch_failures


def main() -> int:
    scenarios = json.loads(SAMPLES_PATH.read_text(encoding="utf-8"))
    total_events = sum(len(sc["events"]) for sc in scenarios)
    headers = {"Authorization": f"Bearer {REVIEWER_TOKEN}"} if REVIEWER_TOKEN else {}

    print("=" * 72)
    print("VoiceGuard Assertion-Validated Deterministic Demo")
    print(f"API Target: {API_URL} | Scenarios: {len(scenarios)} | Events: {total_events}")
    print("=" * 72)

    with httpx.Client(base_url=API_URL, timeout=15.0, trust_env=False, headers=headers) as client:
        wait_for_ready(client)
        ready_info = client.get("/ready").json()
        print(
            f"[READY] Policy Bundle: {ready_info['policy_bundle_version']} "
            f"({ready_info['policy_count']} policies) | AI_ENABLED={ready_info['ai_enabled']} "
            f"| AUTH_ENABLED={ready_info.get('auth_enabled')}"
        )

        t0 = time.perf_counter()
        ingest_headers = {"Authorization": f"Bearer {INGEST_TOKEN}"} if INGEST_TOKEN else {}
        workflow_token = os.getenv(
            "VOICEGUARD_WORKFLOW_TOKEN", os.getenv("API_WORKFLOW_TOKEN", "dev-workflow-token")
        )
        wf_headers = {"Authorization": f"Bearer {workflow_token}"} if workflow_token else {}
        for scenario in scenarios:
            wf_by_seq = {int(w["after_sequence"]): w["payload"] for w in scenario.get("workflow_events", [])}
            for ev in scenario["events"]:
                resp = client.post("/api/v1/events", json=ev, headers=ingest_headers)
                resp.raise_for_status()
                ack = resp.json()
                print(
                    f"  [INGESTED] call={ack['call_id']} seq={ack['sequence_number']} "
                    f"event={ack['event_id']} duplicate={ack['duplicate']}"
                )
                seq_num = int(ev["sequence_number"])
                if seq_num in wf_by_seq:
                    wf_resp = client.post(
                        f"/api/v1/calls/{ev['call_id']}/workflow-events",
                        json=wf_by_seq[seq_num],
                        headers=wf_headers,
                    )
                    if wf_resp.status_code != 409:
                        wf_resp.raise_for_status()
                    print(
                        f"  [WORKFLOW] call={ev['call_id']} type={wf_by_seq[seq_num]['event_type']} "
                        f"external_id={wf_by_seq[seq_num]['external_event_id']} "
                        f"duplicate={wf_resp.status_code == 409}"
                    )

        deadline = time.time() + 90.0
        expected_calls = {sc["events"][0]["call_id"]: sc for sc in scenarios}
        completed: dict[str, dict[str, Any]] = {}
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
            for ar in detail.get("audit_runs", []):
                print(
                    f"  [AI_AUDIT] event={ar['event_id']} model={ar.get('ai_model')} "
                    f"ai_status={ar.get('ai_status')} guard_status={ar.get('ai_guard_status')} "
                    f"latency_ms={ar.get('latency_ms')}"
                )

        require_live_ai = os.getenv("DEMO_REQUIRE_LIVE_AI", "false").strip().lower() in ("1", "true", "yes")
        expected_ctx_model = os.getenv("AI_CONTEXT_MODEL", "llama3.2:3b")
        expected_guard_model = os.getenv("AI_GUARD_MODEL", "llama-guard3:1b")
        monitoring_ai = None
        ai_reviews = None
        if require_live_ai:
            if not ready_info.get("ai_enabled"):
                print("[ERROR] DEMO_REQUIRE_LIVE_AI=true but API reported ai_enabled=false.")
                return 1
            mon_resp = client.get("/api/v1/monitoring/ai")
            mon_resp.raise_for_status()
            monitoring_ai = mon_resp.json()
            rev_resp = client.get("/api/v1/ai-reviews?limit=100&offset=0")
            if rev_resp.status_code == 200:
                ai_reviews = rev_resp.json()

        batch_failures = run_raw_dataset_batch(client, ingest_headers, RAW_BATCH_PATH, RAW_BATCH_LIMIT)

        metrics = client.get("/api/v1/metrics").json()
        failures = validate_demo_results(
            scenarios,
            completed,
            require_live_ai=require_live_ai,
            monitoring_ai=monitoring_ai,
            ai_reviews=ai_reviews,
            expected_context_model=expected_ctx_model,
            expected_guard_model=expected_guard_model,
            metrics=metrics,
        )
        failures.extend(batch_failures)
        print("\n" + "-" * 72)
        print("PIPELINE METRICS")
        print("-" * 72)
        print(json.dumps(metrics, indent=2))
        print(f"Demo execution time: {elapsed:.2f}s.")

        if failures:
            print("\n[ASSERTION FAILURES]")
            for err in failures:
                print(f"  * {err}")
            return 1

        print("\n[ASSERTIONS PASSED] All expected audit statuses, policies, offsets, and invariants verified.")
        return 0


if __name__ == "__main__":
    sys.exit(main())
