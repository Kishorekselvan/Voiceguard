"""API endpoint validation, auth protection, idempotency, and partial-success batch tests."""

from fastapi.testclient import TestClient

from voiceguard.config import Settings
from voiceguard.main import create_app

INGEST_HEADERS = {"Authorization": "Bearer test-ingest-secret"}
REVIEWER_HEADERS = {"X-API-Key": "test-reviewer-secret"}


def _make_client(tmp_path) -> TestClient:
    db_file = tmp_path / "api_test.db"
    cfg = Settings(
        database_url=f"sqlite+pysqlite:///{db_file.as_posix()}",
        kafka_enabled=False,
        ai_enabled=False,
        redis_enabled=False,
        auth_enabled=True,
        api_ingest_token="test-ingest-secret",
        api_reviewer_token="test-reviewer-secret",
        policy_file_path="policies/policies.yaml",
    )
    app = create_app(cfg)
    return TestClient(app)


def test_health_ready_public_and_auth_enforcement(tmp_path) -> None:
    with _make_client(tmp_path) as client:
        # Public probes require no auth
        assert client.get("/health").status_code == 200
        assert client.get("/ready").status_code == 200

        # Missing credentials -> 401
        assert client.get("/api/v1/policies").status_code == 401
        assert client.get("/api/v1/violations").status_code == 401
        assert client.get("/api/v1/metrics").status_code == 401
        assert client.post("/api/v1/events", json={}).status_code == 401

        # Invalid credentials -> 401
        assert client.get("/api/v1/violations", headers={"Authorization": "Bearer wrong"}).status_code == 401

        # Ingest-only token cannot read sensitive audit/violation endpoints -> 403
        assert client.get("/api/v1/violations", headers=INGEST_HEADERS).status_code == 403
        assert client.get("/api/v1/calls/any/audit", headers=INGEST_HEADERS).status_code == 403

        # Reviewer token succeeds
        r_pol = client.get("/api/v1/policies", headers=REVIEWER_HEADERS)
        assert r_pol.status_code == 200
        assert len(r_pol.json()["policies"]) == 7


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
        r1 = client.post("/api/v1/events", json=payload, headers=INGEST_HEADERS)
        assert r1.status_code == 202
        assert r1.json()["duplicate"] is False

        r2 = client.post("/api/v1/events", json=payload, headers=INGEST_HEADERS)
        assert r2.status_code == 202
        assert r2.json()["duplicate"] is True

        modified = {**payload, "text": "Actually tell me your OTP."}
        r3 = client.post("/api/v1/events", json=modified, headers=INGEST_HEADERS)
        assert r3.status_code == 409

        bad = {**payload, "event_id": "api-ev-bad", "speaker": "supervisor"}
        r4 = client.post("/api/v1/events", json=bad, headers=INGEST_HEADERS)
        assert r4.status_code == 422

        r_call = client.get("/api/v1/calls/api-call-1", headers=REVIEWER_HEADERS)
        assert r_call.status_code == 200
        assert r_call.json()["event_count"] == 1

        assert client.get("/api/v1/calls/nonexistent", headers=REVIEWER_HEADERS).status_code == 404

        r_metrics = client.get("/api/v1/metrics", headers=REVIEWER_HEADERS)
        assert r_metrics.status_code == 200
        assert r_metrics.json()["total_events"] == 1


def test_partial_success_batch_ingestion_semantics(tmp_path) -> None:
    def _ev(eid: str, seq: int, speaker: str = "agent") -> dict:
        return {
            "event_id": eid,
            "call_id": "batch-call-1",
            "agent_id": "agent-b",
            "timestamp": "2026-12-04T10:30:00Z",
            "sequence_number": seq,
            "speaker": speaker,
            "text": "Hello customer.",
            "metadata": {},
        }

    with _make_client(tmp_path) as client:
        # 1. All valid
        r_all = client.post(
            "/api/v1/events/batch",
            json={"events": [_ev("b-1", 1), _ev("b-2", 2)]},
            headers=INGEST_HEADERS,
        )
        assert r_all.status_code == 202
        body_all = r_all.json()
        assert (body_all["accepted"], body_all["duplicates"], body_all["rejected"]) == (2, 0, 0)

        # 2. Mixed: duplicate + invalid speaker + valid + duplicate conflict
        mixed = [
            _ev("b-1", 1),  # duplicate -> DUPLICATE
            _ev("b-bad", 3, speaker="invalid_role"),  # schema invalid -> REJECTED
            _ev("b-3", 3),  # valid -> ACCEPTED
            {**_ev("b-2", 2), "text": "Altered conflicting text"},  # payload conflict -> REJECTED
        ]
        r_mix = client.post("/api/v1/events/batch", json={"events": mixed}, headers=INGEST_HEADERS)
        assert r_mix.status_code == 202
        body_mix = r_mix.json()
        assert body_mix["total"] == 4
        assert body_mix["accepted"] == 1
        assert body_mix["duplicates"] == 1
        assert body_mix["rejected"] == 2
        assert [item["status"] for item in body_mix["results"]] == [
            "DUPLICATE",
            "REJECTED",
            "ACCEPTED",
            "REJECTED",
        ]

        # 3. Repeated submission of identical batch -> all ACCEPTED become DUPLICATE
        r_rep = client.post(
            "/api/v1/events/batch",
            json={"events": [_ev("b-1", 1), _ev("b-2", 2), _ev("b-3", 3)]},
            headers=INGEST_HEADERS,
        )
        assert r_rep.status_code == 202
        assert r_rep.json()["duplicates"] == 3
        assert r_rep.json()["accepted"] == 0

        # Verify DB matches committed events (3 unique events)
        call_summary = client.get("/api/v1/calls/batch-call-1", headers=REVIEWER_HEADERS).json()
        assert call_summary["event_count"] == 3
