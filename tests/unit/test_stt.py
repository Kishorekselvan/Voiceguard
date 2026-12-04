"""Unit tests for local faster-whisper STT service, temp cleanup, and /api/v1/transcribe."""

import io
import wave
from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import select

from voiceguard.config import Settings
from voiceguard.database.models import Call, TranscriptEvent
from voiceguard.main import create_app
from voiceguard.stt.service import AudioValidationError, FasterWhisperSTTService


def _make_wav_bytes(duration_seconds: float = 0.2, sample_rate: int = 16000) -> bytes:
    buf = io.BytesIO()
    n_frames = int(duration_seconds * sample_rate)
    with wave.open(buf, "wb") as wf:
        wf.setnchannels(1)
        wf.setsampwidth(2)
        wf.setframerate(sample_rate)
        wf.writeframes(b"\x00\x00" * n_frames)
    return buf.getvalue()


def _stt_settings(**overrides) -> Settings:
    defaults = dict(
        database_url="sqlite+pysqlite:///:memory:",
        kafka_enabled=False,
        auth_enabled=True,
        api_ingest_token="ingest-secret-token-1234",
        api_reviewer_token="reviewer-secret-token-1234",
        api_workflow_token="workflow-secret-token-1234",
        ai_required=False,
        ai_enabled=False,
        stt_enabled=True,
        stt_max_file_bytes=1024 * 1024,
        stt_max_duration_seconds=5.0,
    )
    defaults.update(overrides)
    return Settings(**defaults)


class _MockWhisperModel:
    def transcribe(self, _path: str, vad_filter: bool = False):
        segs = [SimpleNamespace(start=0.0, end=1.2, text="Please provide your verification code.")]
        info = SimpleNamespace(language="en", duration=1.2)
        return segs, info


def test_stt_valid_wav_timestamps_speaker_and_temp_cleanup(tmp_path, monkeypatch) -> None:
    created_tmps: list[str] = []
    orig_ntf = __import__("tempfile").NamedTemporaryFile

    def tracking_ntf(*args, **kwargs):
        f = orig_ntf(*args, **kwargs)
        created_tmps.append(f.name)
        return f

    monkeypatch.setattr("voiceguard.stt.service.tempfile.NamedTemporaryFile", tracking_ntf)
    svc = FasterWhisperSTTService(_stt_settings(), model_factory=lambda *_: _MockWhisperModel())
    res = svc.transcribe_bytes(_make_wav_bytes(), "../unsafe/path/call_audio.wav")

    assert res.status == "completed"
    assert res.language == "en"
    assert res.transcript == "Please provide your verification code."
    assert len(res.segments) == 1
    assert res.segments[0].start == 0.0
    assert res.segments[0].end == 1.2
    assert res.segments[0].speaker == "unknown"
    assert created_tmps and not any(__import__("os").path.exists(p) for p in created_tmps)


def test_stt_validation_and_failure_modes() -> None:
    svc = FasterWhisperSTTService(_stt_settings(stt_max_file_bytes=50))
    with pytest.raises(AudioValidationError):
        svc.transcribe_bytes(b"hello", "notes.txt")
    with pytest.raises(AudioValidationError):
        svc.transcribe_bytes(b"", "empty.wav")
    with pytest.raises(AudioValidationError):
        svc.transcribe_bytes(b"0" * 100, "big.wav")

    # Model unavailable
    unavail = FasterWhisperSTTService(
        _stt_settings(),
        model_factory=lambda *_: (_ for _ in ()).throw(RuntimeError("weights missing")),
    )
    r_unavail = unavail.transcribe_bytes(_make_wav_bytes(), "ok.wav")
    assert r_unavail.status == "unavailable"

    # Transcription failure
    class _BoomModel:
        def transcribe(self, _p, vad_filter=False):
            raise RuntimeError("decode boom")

    fail_svc = FasterWhisperSTTService(_stt_settings(), model_factory=lambda *_: _BoomModel())
    r_fail = fail_svc.transcribe_bytes(_make_wav_bytes(), "ok.wav")
    assert r_fail.status == "failed"

    # Timeout
    class _SlowModel:
        def transcribe(self, _p, vad_filter=False):
            __import__("time").sleep(0.5)
            return [], None

    slow_svc = FasterWhisperSTTService(
        _stt_settings(stt_timeout_seconds=0.05),
        model_factory=lambda *_: _SlowModel(),
    )
    r_timeout = slow_svc.transcribe_bytes(_make_wav_bytes(), "ok.wav")
    assert r_timeout.status == "timeout"


def test_transcribe_endpoint_auth_and_optional_audit_submission() -> None:
    cfg = _stt_settings()
    app = create_app(cfg)
    ingest_h = {"Authorization": f"Bearer {cfg.api_ingest_token}"}
    rev_h = {"Authorization": f"Bearer {cfg.api_reviewer_token}"}

    with TestClient(app) as client:
        app.state.stt_service = FasterWhisperSTTService(cfg, model_factory=lambda *_: _MockWhisperModel())
        wav = _make_wav_bytes()

        # Auth enforced
        assert client.post("/api/v1/transcribe", files={"file": ("a.wav", wav, "audio/wav")}).status_code == 401
        assert (
            client.post(
                "/api/v1/transcribe", files={"file": ("a.wav", wav, "audio/wav")}, headers=rev_h
            ).status_code
            == 403
        )

        # Transcription only -> does NOT create audit/call rows
        r1 = client.post("/api/v1/transcribe", files={"file": ("a.wav", wav, "audio/wav")}, headers=ingest_h)
        assert r1.status_code == 200
        assert r1.json()["submitted_to_audit"] is False
        with app.state.session_factory() as s:
            assert s.execute(select(Call)).scalars().all() == []

        # Transcription + submit_to_audit=True -> reuses ingest_transcript_event
        r2 = client.post(
            "/api/v1/transcribe",
            files={"file": ("a.wav", wav, "audio/wav")},
            data={"submit_to_audit": "true", "call_id": "stt-call-1", "speaker": "agent"},
            headers=ingest_h,
        )
        assert r2.status_code == 200
        assert r2.json()["submitted_to_audit"] is True
        with app.state.session_factory() as s:
            evs = s.execute(select(TranscriptEvent).where(TranscriptEvent.call_id == "stt-call-1")).scalars().all()
            assert len(evs) == 1
            assert evs[0].text == "Please provide your verification code."

        # Existing text ingestion endpoint remains unchanged
        r3 = client.post(
            "/api/v1/events",
            json={
                "event_id": "text-e1",
                "call_id": "text-call-1",
                "agent_id": "a1",
                "timestamp": "2026-12-04T12:00:00Z",
                "sequence_number": 1,
                "speaker": "agent",
                "text": "Hello, how may I help you?",
                "metadata": {},
            },
            headers=ingest_h,
        )
        assert r3.status_code == 202
