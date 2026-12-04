"""Unit test verifying POST /api/v1/transcribe returns HTTP 503 when STT dependencies are absent."""

import builtins

from fastapi.testclient import TestClient

from voiceguard.config import Settings
from voiceguard.main import create_app


def test_transcribe_returns_503_when_faster_whisper_missing(monkeypatch) -> None:
    real_import = builtins.__import__

    def fake_import(name, globals=None, locals=None, fromlist=(), level=0):
        if name == "faster_whisper":
            raise ImportError("No module named 'faster_whisper'")
        return real_import(name, globals, locals, fromlist, level)

    monkeypatch.setattr(builtins, "__import__", fake_import)

    settings = Settings(
        database_url="sqlite+pysqlite:///:memory:",
        kafka_enabled=False,
        auth_enabled=True,
        api_ingest_token="ingest-secret-token-1234",
        api_reviewer_token="reviewer-secret-token-1234",
        api_workflow_token="workflow-secret-token-1234",
        ai_enabled=False,
        ai_required=False,
        stt_enabled=True,
    )
    app = create_app(settings)
    with TestClient(app) as client:
        resp = client.post(
            "/api/v1/transcribe",
            headers={"Authorization": f"Bearer {settings.api_ingest_token}"},
            files={"file": ("sample.wav", b"RIFF0000WAVEfmt ", "audio/wav")},
        )
    assert resp.status_code == 503
    assert "faster-whisper" in resp.json()["detail"]
