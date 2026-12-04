"""Locust load simulation with run-ID isolation, rate-controlled pacing, and mode-specific workloads."""

import os
from datetime import UTC, datetime
from itertools import count
from uuid import uuid4

from locust import HttpUser, between, constant_throughput, task

from benchmarks.workloads.utterances import pick_utterance

_RUN_TAG = os.getenv("VOICEGUARD_BENCHMARK_RUN_ID", uuid4().hex[:12])
_WORKLOAD_MODE = os.getenv("VOICEGUARD_WORKLOAD_MODE", "hybrid").strip().lower()
_TARGET_RPS_ENV = os.getenv("VOICEGUARD_TARGET_RPS", "").strip()
_USERS_ENV = max(1, int(os.getenv("VOICEGUARD_LOCUST_USERS", "10")))
_CALL_SEQ = count(1)

_INGEST_TOKEN = os.getenv("VOICEGUARD_INGEST_TOKEN", os.getenv("API_INGEST_TOKEN", "dev-ingest-token"))
_AUTH_TOKEN = os.getenv("VOICEGUARD_REVIEWER_TOKEN", os.getenv("API_REVIEWER_TOKEN", "dev-reviewer-token"))
_WORKFLOW_TOKEN = os.getenv("VOICEGUARD_WORKFLOW_TOKEN", os.getenv("API_WORKFLOW_TOKEN", "dev-workflow-token"))


class VoiceGuardUser(HttpUser):
    """Simulates voice agents streaming transcript chunks + authenticated verification workflow events."""

    if _TARGET_RPS_ENV:
        wait_time = constant_throughput(max(0.1, float(_TARGET_RPS_ENV) / float(_USERS_ENV)))
    else:
        wait_time = between(
            float(os.getenv("LOCUST_WAIT_MIN", "0.05")),
            float(os.getenv("LOCUST_WAIT_MAX", "0.2")),
        )

    def on_start(self) -> None:
        self.client.trust_env = False
        self.ingest_headers = {"Authorization": f"Bearer {_INGEST_TOKEN}"} if _INGEST_TOKEN else {}
        self.auth_headers = {"Authorization": f"Bearer {_AUTH_TOKEN}"} if _AUTH_TOKEN else {}
        self.wf_headers = {"Authorization": f"Bearer {_WORKFLOW_TOKEN}"} if _WORKFLOW_TOKEN else self.auth_headers
        idx = next(_CALL_SEQ)
        self.call_id = f"bench-{_RUN_TAG}-call-{idx}"
        self.agent_id = f"bench-agent-{(idx % 50) + 1:03d}"
        self.seq = 0
        self.verified = False

    @task(8)
    def send_transcript_event(self) -> None:
        self.seq += 1
        seq_to_send = self.seq
        if _WORKLOAD_MODE == "out_of_order" and self.seq % 2 == 1:
            seq_to_send = self.seq + 1
        elif _WORKLOAD_MODE == "out_of_order" and self.seq % 2 == 0:
            seq_to_send = self.seq - 1

        if seq_to_send == 1:
            speaker = "agent"
            text = "Hello, before we proceed please verify your date of birth and full name."
        else:
            speaker, text = pick_utterance(_WORKLOAD_MODE)

        payload = {
            "event_id": f"{self.call_id}-ev-{seq_to_send}",
            "call_id": self.call_id,
            "agent_id": self.agent_id,
            "timestamp": datetime.now(UTC).isoformat(),
            "sequence_number": seq_to_send,
            "speaker": speaker,
            "text": text,
            "metadata": {"benchmark": True, "extensions": {"benchmark_run_id": _RUN_TAG}},
        }
        self.client.post("/api/v1/events", json=payload, headers=self.ingest_headers, name="/api/v1/events")

        if seq_to_send == 1 and not self.verified:
            wf_payload = {
                "external_event_id": f"{self.call_id}-wf-verify",
                "event_type": "VERIFICATION_CONFIRMED",
                "actor_id": "bench-kyc-service",
                "provenance": "locust-workflow",
                "occurred_at": datetime.now(UTC).isoformat(),
                "verification_session_id": f"{self.call_id}:gen-1",
                "verification_generation": 1,
            }
            self.client.post(
                f"/api/v1/calls/{self.call_id}/workflow-events",
                json=wf_payload,
                headers=self.wf_headers,
                name="/api/v1/calls/{call_id}/workflow-events",
            )
            self.verified = True

        dup_mod = 2 if _WORKLOAD_MODE == "duplicate_heavy" else 10
        if self.seq % dup_mod == 0:
            self.client.post(
                "/api/v1/events",
                json=payload,
                headers=self.ingest_headers,
                name="/api/v1/events [duplicate]",
            )

    @task(2)
    def fetch_call_audit(self) -> None:
        if self.seq == 0:
            return
        self.client.get(
            f"/api/v1/calls/{self.call_id}/audit",
            headers=self.auth_headers,
            name="/api/v1/calls/{call_id}/audit",
        )
