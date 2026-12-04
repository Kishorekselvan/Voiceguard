"""Local Speech-to-Text (STT) service powered by faster-whisper with safe temp cleanup."""

import os
import re
import tempfile
import wave
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from concurrent.futures import TimeoutError as FuturesTimeoutError
from pathlib import Path
from typing import Any, Literal

from pydantic import BaseModel, Field

from voiceguard.config import Settings
from voiceguard.observability.logging import get_logger

logger = get_logger(__name__)

SUPPORTED_AUDIO_EXTENSIONS: frozenset[str] = frozenset({".wav", ".mp3", ".m4a", ".ogg", ".flac"})
_SAFE_FILENAME_RE = re.compile(r"[^A-Za-z0-9._-]+")


class AudioValidationError(ValueError):
    """Raised when uploaded or referenced audio fails format, size, or duration validation."""


class TranscriptionSegment(BaseModel):
    """Single timestamped speech segment; speaker defaults to 'unknown' without diarization."""

    start: float = Field(..., ge=0.0)
    end: float = Field(..., ge=0.0)
    text: str
    speaker: str = Field(default="unknown", min_length=1, max_length=64)


class TranscriptionResult(BaseModel):
    """Structured Speech-to-Text output matching VoiceGuard's Pydantic conventions."""

    transcript: str
    segments: list[TranscriptionSegment] = Field(default_factory=list)
    language: str | None = None
    model: str
    status: Literal["completed", "failed", "unavailable", "timeout"]
    duration_seconds: float | None = None
    error: str | None = None


def sanitize_audio_filename(filename: str | None) -> str:
    """Strip directory components and unsafe characters from an uploaded audio filename."""
    base = Path(filename or "audio.wav").name
    cleaned = _SAFE_FILENAME_RE.sub("_", base).strip("._")
    return cleaned or "audio.wav"


def _normalize_transcript_text(text: str) -> str:
    return " ".join(text.split()).strip()


def _probe_wav_duration(path: Path) -> float | None:
    try:
        with wave.open(str(path), "rb") as wf:
            frames = wf.getnframes()
            rate = wf.getframerate()
            if rate > 0:
                return round(frames / float(rate), 3)
    except Exception:  # noqa: BLE001
        return None
    return None


class FasterWhisperSTTService:
    """Isolated local STT wrapper around faster-whisper (CPU int8 by default, no GPU required)."""

    def __init__(
        self,
        settings: Settings,
        model_factory: Callable[[str, str, str], Any] | None = None,
    ) -> None:
        self.settings = settings
        self._model_factory = model_factory
        self._model: Any = None

    def _get_model(self) -> Any:
        if self._model is not None:
            return self._model
        if self._model_factory is not None:
            self._model = self._model_factory(
                self.settings.stt_model,
                self.settings.stt_device,
                self.settings.stt_compute_type,
            )
            return self._model
        from faster_whisper import WhisperModel

        self._model = WhisperModel(
            self.settings.stt_model,
            device=self.settings.stt_device,
            compute_type=self.settings.stt_compute_type,
        )
        return self._model

    def validate_audio_bytes(self, data: bytes, filename: str | None) -> tuple[str, str]:
        """Validate extension and byte-size bounds, returning (safe_name, extension)."""
        safe_name = sanitize_audio_filename(filename)
        ext = Path(safe_name).suffix.lower()
        if ext not in SUPPORTED_AUDIO_EXTENSIONS:
            raise AudioValidationError(
                f"Unsupported audio format '{ext or 'none'}'. Supported: {sorted(SUPPORTED_AUDIO_EXTENSIONS)}"
            )
        if not data:
            raise AudioValidationError("Audio payload is empty (0 bytes).")
        if len(data) > self.settings.stt_max_file_bytes:
            raise AudioValidationError(
                f"Audio payload ({len(data)} bytes) exceeds max limit of {self.settings.stt_max_file_bytes} bytes."
            )
        return safe_name, ext

    def transcribe_file(self, audio_path: str | Path) -> TranscriptionResult:
        """Transcribe an existing local audio file without modifying or deleting it."""
        path = Path(audio_path)
        if not path.exists() or not path.is_file():
            raise AudioValidationError(f"Audio file '{path}' does not exist.")
        ext = path.suffix.lower()
        if ext not in SUPPORTED_AUDIO_EXTENSIONS:
            raise AudioValidationError(
                f"Unsupported audio format '{ext or 'none'}'. Supported: {sorted(SUPPORTED_AUDIO_EXTENSIONS)}"
            )
        size = path.stat().st_size
        if size == 0:
            raise AudioValidationError(f"Audio file '{path.name}' is empty (0 bytes).")
        if size > self.settings.stt_max_file_bytes:
            raise AudioValidationError(
                f"Audio file '{path.name}' ({size} bytes) exceeds max {self.settings.stt_max_file_bytes} bytes."
            )

        if ext == ".wav":
            wav_dur = _probe_wav_duration(path)
            if wav_dur is not None and wav_dur > self.settings.stt_max_duration_seconds:
                raise AudioValidationError(
                    f"Audio duration {wav_dur:.1f}s exceeds max {self.settings.stt_max_duration_seconds:.1f}s."
                )

        if not self.settings.stt_enabled:
            return TranscriptionResult(
                transcript="",
                segments=[],
                language=None,
                model=self.settings.stt_model,
                status="unavailable",
                error="STT is disabled by configuration (STT_ENABLED=false).",
            )

        try:
            model = self._get_model()
        except ImportError as exc:
            logger.warning("STT dependencies missing", extra={"extra_data": {"error": str(exc)}})
            return TranscriptionResult(
                transcript="",
                segments=[],
                language=None,
                model=self.settings.stt_model,
                status="unavailable",
                error="STT dependencies (faster-whisper) are not installed in this runtime image.",
            )
        except Exception as exc:  # noqa: BLE001
            logger.warning("STT model unavailable", extra={"extra_data": {"error": str(exc)}})
            return TranscriptionResult(
                transcript="",
                segments=[],
                language=None,
                model=self.settings.stt_model,
                status="unavailable",
                error=f"STT model unavailable: {exc}",
            )

        def _run_inference() -> tuple[list[TranscriptionSegment], str | None, float | None]:
            raw_segments, info = model.transcribe(str(path), vad_filter=False)
            segments_out: list[TranscriptionSegment] = []
            for seg in raw_segments:
                txt = _normalize_transcript_text(str(getattr(seg, "text", "")))
                if not txt:
                    continue
                start_s = max(0.0, round(float(getattr(seg, "start", 0.0)), 3))
                end_s = max(start_s, round(float(getattr(seg, "end", start_s)), 3))
                segments_out.append(
                    TranscriptionSegment(start=start_s, end=end_s, text=txt, speaker="unknown")
                )
            lang = getattr(info, "language", None) if info is not None else None
            dur = getattr(info, "duration", None) if info is not None else None
            return segments_out, (str(lang) if lang else None), (float(dur) if dur is not None else None)

        try:
            with ThreadPoolExecutor(max_workers=1) as pool:
                future = pool.submit(_run_inference)
                segments, language, duration = future.result(timeout=self.settings.stt_timeout_seconds)
        except FuturesTimeoutError:
            return TranscriptionResult(
                transcript="",
                segments=[],
                language=None,
                model=self.settings.stt_model,
                status="timeout",
                error=f"STT transcription timed out after {self.settings.stt_timeout_seconds}s.",
            )
        except Exception as exc:  # noqa: BLE001
            logger.warning("STT transcription failed", extra={"extra_data": {"error": str(exc)}})
            return TranscriptionResult(
                transcript="",
                segments=[],
                language=None,
                model=self.settings.stt_model,
                status="failed",
                error=f"STT transcription failed: {exc}",
            )

        if duration is not None and duration > self.settings.stt_max_duration_seconds:
            raise AudioValidationError(
                f"Audio duration {duration:.1f}s exceeds max {self.settings.stt_max_duration_seconds:.1f}s."
            )

        full_text = _normalize_transcript_text(" ".join(s.text for s in segments))
        return TranscriptionResult(
            transcript=full_text,
            segments=segments,
            language=language,
            model=self.settings.stt_model,
            status="completed",
            duration_seconds=round(duration, 3) if duration is not None else None,
        )

    def transcribe_bytes(self, data: bytes, filename: str | None) -> TranscriptionResult:
        """Validate uploaded audio bytes, transcribe via temporary file, and always clean up."""
        _safe_name, ext = self.validate_audio_bytes(data, filename)
        tmp_path: str | None = None
        try:
            with tempfile.NamedTemporaryFile(delete=False, suffix=ext) as tmp:
                tmp.write(data)
                tmp_path = tmp.name
            return self.transcribe_file(tmp_path)
        finally:
            if tmp_path and os.path.exists(tmp_path):
                try:
                    os.unlink(tmp_path)
                except OSError:
                    pass
