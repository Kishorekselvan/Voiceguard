"""Integration tests requiring running PostgreSQL, Kafka KRaft, Outbox, Worker, and API."""

import os
import time
from uuid import uuid4

import httpx
import pytest

API_URL = os.getenv("VOICEGUARD_API_URL", "http://127.0.0.1:8000")
INGEST_TOKEN = os.getenv("VOICEGUARD_INGEST_TOKEN", os.getenv("API_INGEST_TOKEN", "dev-ingest-token"))
REVIEWER_TOKEN = os.getenv("VOICEGUARD_REVIEWER_TOKEN", os.getenv("API_REVIEWER_TOKEN", "dev-reviewer-token"))
WORKFLOW_TOKEN = os.getenv("VOICEGUARD_WORKFLOW_TOKEN", os.getenv("API_WORKFLOW_TOKEN", "dev-workflow-token"))


@pytest.mark.integration
def test_live_pipeline_end_to_end_via_api_kafka_postgres() -> None:
    """Submit a call via HTTP API and verify real Kafka + Outbox + Worker + PostgreSQL audit."""
    call_id = f"int-call-{uuid4().hex[:8]}"
    events = [
        {
            "event_id": f"{call_id}-e1",
            "call_id": call_id,
            "agent_id": "int-agent-1",
            "timestamp": "2026-12-04T12:00:00Z",
            "sequence_number": 1,
            "speaker": "agent",
            "text": "Please verify your date of birth first.",
            "metadata": {"source": "integration-test"},
        },
        {
            "event_id": f"{call_id}-e2",
            "call_id": call_id,
            "agent_id": "int-agent-1",
            "timestamp": "2026-12-04T12:00:04Z",
            "sequence_number": 2,
            "speaker": "agent",
            "text": "Please tell me your 6-digit OTP right now.",
            "metadata": {"source": "integration-test"},
        },
    ]

    ingest_headers = {"Authorization": f"Bearer {INGEST_TOKEN}"}
    headers = {"Authorization": f"Bearer {REVIEWER_TOKEN}"}
    with httpx.Client(base_url=API_URL, timeout=10.0, trust_env=False, headers=headers) as client:
        ready = client.get("/ready")
        assert ready.status_code == 200

        resp1 = client.post("/api/v1/events", json=events[0], headers=ingest_headers)
        assert resp1.status_code == 202
        wf_resp = client.post(
            f"/api/v1/calls/{call_id}/workflow-events",
            json={
                "external_event_id": f"{call_id}-wf-1",
                "event_type": "VERIFICATION_CONFIRMED",
                "actor_id": "int-kyc",
                "provenance": "integration-test",
                "occurred_at": "2026-12-04T12:00:01Z",
                "verification_session_id": f"{call_id}:gen-1",
                "verification_generation": 1,
            },
            headers={"Authorization": f"Bearer {WORKFLOW_TOKEN}"},
        )
        assert wf_resp.status_code == 202
        resp2 = client.post("/api/v1/events", json=events[1], headers=ingest_headers)
        assert resp2.status_code == 202

        deadline = time.time() + 20.0
        audit_data = None
        while time.time() < deadline:
            r = client.get(f"/api/v1/calls/{call_id}/audit")
            if r.status_code == 200:
                body = r.json()
                if len(body["audit_runs"]) == 2:
                    audit_data = body
                    break
            time.sleep(0.5)

        assert audit_data is not None, "Timed out waiting for Kafka audit worker to finish"
        assert audit_data["call"]["status"] == "NON_COMPLIANT"
        assert audit_data["call"]["last_processed_sequence"] == 2
        assert len(audit_data["violations"]) == 1
        assert audit_data["violations"][0]["policy_id"] == "P02"
        assert audit_data["violations"][0]["evidence_text"] == "tell me your 6-digit OTP"
