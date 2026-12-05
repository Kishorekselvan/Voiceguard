"""Unit & API tests for unlimited-item transcript batch ingestion and streaming NDJSON."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path
from uuid import uuid4

from fastapi.testclient import TestClient

from voiceguard.config import Settings
from voiceguard.main import create_app
from voiceguard.messaging.batch_worker import process_batch_chunk
from voiceguard.schemas.events import TranscriptEventBatchIn


def _test_settings() -> Settings:
    return Settings(
        database_url="sqlite+pysqlite:///:memory:",
        kafka_enabled=False,
        auth_enabled=True,
        api_ingest_token="test-ingest-token-1234",
        api_reviewer_token="test-reviewer-token-1234",
        api_workflow_token="test-workflow-token-1234",
        ai_enabled=False,
        ai_required=False,
        batch_stream_flush_size=50,
        batch_worker_chunk_size=100,
    )


def _sample_event(idx: int, call_id: str | None = None, text: str = "Hello, how can I help?") -> dict:
    return {
        "event_id": f"ev-{idx}-{uuid4().hex[:6]}",
        "call_id": call_id or f"call-{idx // 2}",
        "agent_id": "agent-batch-1",
        "timestamp": datetime.now(UTC).isoformat(),
        "sequence_number": (idx % 2) + 1,
        "speaker": "agent",
        "text": text,
        "metadata": {"channel": "voice"},
    }


def test_no_500_limit_in_schema_or_frontend() -> None:
    events = [_sample_event(i) for i in range(650)]
    batch = TranscriptEventBatchIn(events=events)
    assert len(batch.events) == 650

    ingestion_tsx = Path("frontend/src/pages/IngestionPage.tsx").read_text(encoding="utf-8")
    assert "max_length=500" not in ingestion_tsx
    assert "list.length > 500" not in ingestion_tsx
    assert "up to 500" not in ingestion_tsx
    assert "file.text()" not in ingestion_tsx
    assert "JSON.parse(fullText)" not in ingestion_tsx


def test_legacy_batch_endpoint_accepts_over_500_items() -> None:
    app = create_app(_test_settings())
    with TestClient(app) as client:
        events = [_sample_event(i) for i in range(550)]
        resp = client.post(
            "/api/v1/events/batch",
            json={"events": events},
            headers={"Authorization": "Bearer test-ingest-token-1234"},
        )
        assert resp.status_code == 202
        body = resp.json()
        assert body["total"] == 550
        assert body["accepted"] == 550
        assert body["rejected"] == 0


def test_durable_batch_streaming_1200_items_pagination_and_worker() -> None:
    settings = _test_settings()
    app = create_app(settings)
    ingest_headers = {"Authorization": "Bearer test-ingest-token-1234"}
    reviewer_headers = {"Authorization": "Bearer test-reviewer-token-1234"}

    with TestClient(app) as client:
        # Reviewer token cannot create batch
        unauth = client.post("/api/v1/batches", headers=reviewer_headers)
        assert unauth.status_code == 403

        # Create batch
        c_resp = client.post("/api/v1/batches?source_type=TEST_NDJSON", headers=ingest_headers)
        assert c_resp.status_code == 201
        batch_id = c_resp.json()["batch_id"]

        # Add 1 single item
        s_resp = client.post(
            f"/api/v1/batches/{batch_id}/items",
            json=_sample_event(0, call_id="single-item-call"),
            headers=ingest_headers,
        )
        assert s_resp.status_code == 202
        assert s_resp.json()["status"] == "VALIDATED"

        # Stream 1,200 NDJSON lines + 2 invalid lines (malformed JSON + missing required field)
        lines = [json.dumps(_sample_event(i + 1)) for i in range(1200)]
        lines.insert(10, "{not-valid-json")
        lines.insert(500, json.dumps({"event_id": "bad-item", "call_id": "bad-call"}))
        ndjson_body = "\n".join(lines) + "\n"

        b_resp = client.post(
            f"/api/v1/batches/{batch_id}/items:bulk",
            content=ndjson_body,
            headers={**ingest_headers, "Content-Type": "application/x-ndjson"},
        )
        assert b_resp.status_code == 202
        bulk = b_resp.json()
        assert bulk["lines_processed"] == 1202
        assert bulk["validated"] == 1200
        assert bulk["rejected"] == 2
        assert bulk["total_received"] == 1203

        # Finalize idempotently
        f1 = client.post(f"/api/v1/batches/{batch_id}/finalize", headers=ingest_headers)
        f2 = client.post(f"/api/v1/batches/{batch_id}/finalize", headers=ingest_headers)
        assert f1.status_code == 202 and f2.status_code == 202
        assert f1.json()["queued_count"] == 1201

        # Cursor-paginated items retrieval while queued
        p1 = client.get(f"/api/v1/batches/{batch_id}/items?after_index=0&limit=100", headers=ingest_headers)
        assert p1.status_code == 200
        p1_data = p1.json()
        assert len(p1_data["items"]) == 100
        assert p1_data["has_more"] is True
        p2 = client.get(
            f"/api/v1/batches/{batch_id}/items?after_index={p1_data['next_after_index']}&limit=100",
            headers=ingest_headers,
        )
        assert p2.status_code == 200
        assert p2.json()["items"][0]["item_index"] > p1_data["items"][-1]["item_index"]

        # Process all queued items in bounded chunks via batch_worker
        total_claimed = 0
        while True:
            claimed = process_batch_chunk(app.state.session_factory, settings)
            if claimed == 0:
                break
            total_claimed += claimed
        assert total_claimed == 1201

        # Check reconciled batch status
        st = client.get(f"/api/v1/batches/{batch_id}", headers=ingest_headers)
        assert st.status_code == 200
        st_data = st.json()
        assert st_data["status"] == "COMPLETED_WITH_ERRORS"
        assert st_data["accepted_count"] == 1201
        assert st_data["rejected_count"] == 2
        assert st_data["queued_count"] == 0

        # Idempotent retry when nothing retryable
        r_resp = client.post(f"/api/v1/batches/{batch_id}/retry", headers=ingest_headers)
        assert r_resp.status_code == 202
        assert r_resp.json()["retried_count"] == 0
