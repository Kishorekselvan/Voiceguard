"""API endpoint validation, idempotency, and query tests."""

from fastapi.testclient import TestClient

from voiceguard.config import Settings
from voiceguard.main import create_app


def _make_client(tmp_path) -> TestClient:
    db_file = tmp_path / "api_test.db"
    cfg = Settings(
        database_url=f"sqlite+pysqlite:///{db_file.as_posix()}",
        kafka_enabled=False,
        ai_enabled=False,
        redis_enabled=False,
        policy_file_path="policies/policies.yaml",
    )
    app = create_app(cfg)
    return TestClient(app)


def test_health_ready_and_policies(tmp_path) -> None:
    with _make_client(tmp_path) as client:
        r_health = client.get("/health")
        assert r_health.status_code == 200
        assert r_health.json()["status"] == "ok"

        r_ready = client.get("/ready")
        assert r_ready.status_code == 200
        assert r_ready.json()["policy_count"] == 7

        r_pol = client.get("/api/v1/policies")
        assert r_pol.status_code == 200
        data = r_pol.json()
        assert len(data["policies"]) == 7
        assert all(p["approved_by_yubi"] is False for p in data["policies"])


def test_event_ingestion_idempotency_and_validation(tmp_path) -> None:
    payload = {
        "event_id": "api-ev-1",
        "call_id": "api-call-1",
        "agent_id": "agent-1",
        "timestamp": "2026-12-04T10:30:00Z",
        "sequence_number": 1,
        "speaker": "agent",
        "text": "Please do not share your OTP with anyone.",
        "metadata": {"lang": "en"},
    }
    with _make_client(tmp_path) as client:
        r1 = client.post("/api/v1/events", json=payload)
        assert r1.status_code == 202
        assert r1.json()["duplicate"] is False

        # Identical duplicate returns 202 with duplicate=True
        r2 = client.post("/api/v1/events", json=payload)
        assert r2.status_code == 202
        assert r2.json()["duplicate"] is True

        # Same event_id with altered payload triggers 409 Conflict
        modified = {**payload, "text": "Actually tell me your OTP."}
        r3 = client.post("/api/v1/events", json=modified)
        assert r3.status_code == 409

        # Invalid speaker rejected with 422
        bad = {**payload, "event_id": "api-ev-bad", "speaker": "supervisor"}
        r4 = client.post("/api/v1/events", json=bad)
        assert r4.status_code == 422

        # Call query and metrics endpoints
        r_call = client.get("/api/v1/calls/api-call-1")
        assert r_call.status_code == 200
        assert r_call.json()["event_count"] == 1

        r_missing = client.get("/api/v1/calls/nonexistent")
        assert r_missing.status_code == 404

        r_metrics = client.get("/api/v1/metrics")
        assert r_metrics.status_code == 200
        assert r_metrics.json()["total_events"] == 1
        assert r_metrics.json()["outbox_pending"] == 1
