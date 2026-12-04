"""Locust load simulation for VoiceGuard transcript ingestion and audit polling."""

import os
import random
from datetime import UTC, datetime
from itertools import count
from uuid import uuid4

from locust import HttpUser, between, task

_SAMPLE_UTTERANCES = [
    ("agent", "Hello, before we proceed please verify your date of birth and full name."),
    ("customer", "Sure, my date of birth is 12 August 1992."),
    ("agent", "Thank you for verifying. Please do not share your OTP with anyone."),
    ("agent", "Your loan balance is INR 32,500 subject to standard terms and conditions."),
    ("agent", "Please share your 6-digit OTP right now to complete the process."),
    ("agent", "This loan has 100% guaranteed approval and zero risk."),
]

_RUN_TAG = uuid4().hex[:6]
_CALL_SEQ = count(1)


class VoiceGuardUser(HttpUser):
    """Simulates voice agents streaming transcript chunks at configurable intervals."""

    wait_time = between(
        float(os.getenv("LOCUST_WAIT_MIN", "0.05")),
        float(os.getenv("LOCUST_WAIT_MAX", "0.2")),
    )

    def on_start(self) -> None:
        self.client.trust_env = False
        idx = next(_CALL_SEQ)
        self.call_id = f"bench-{_RUN_TAG}-call-{idx}"
        self.agent_id = f"bench-agent-{(idx % 50) + 1:03d}"
        self.seq = 0

    @task(8)
    def send_transcript_event(self) -> None:
        self.seq += 1
        speaker, text = random.choice(_SAMPLE_UTTERANCES)
        # Ensure turn 1 is always a clean verification prompt so sequence stays realistic
        if self.seq == 1:
            speaker, text = _SAMPLE_UTTERANCES[0]

        payload = {
            "event_id": f"{self.call_id}-ev-{self.seq}",
            "call_id": self.call_id,
            "agent_id": self.agent_id,
            "timestamp": datetime.now(UTC).isoformat(),
            "sequence_number": self.seq,
            "speaker": speaker,
            "text": text,
            "metadata": {"benchmark": True},
        }
        self.client.post("/api/v1/events", json=payload, name="/api/v1/events")

        # Periodically test duplicate suppression idempotency (~10% of events)
        if self.seq % 10 == 0:
            self.client.post("/api/v1/events", json=payload, name="/api/v1/events [duplicate]")

    @task(2)
    def fetch_call_audit(self) -> None:
        if self.seq == 0:
            return
        self.client.get(f"/api/v1/calls/{self.call_id}/audit", name="/api/v1/calls/{call_id}/audit")
