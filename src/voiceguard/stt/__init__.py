"""Local Speech-to-Text (STT) module using faster-whisper."""

from voiceguard.stt.service import (
    SUPPORTED_AUDIO_EXTENSIONS,
    AudioValidationError,
    FasterWhisperSTTService,
    TranscriptionResult,
    TranscriptionSegment,
)

__all__ = [
    "SUPPORTED_AUDIO_EXTENSIONS",
    "AudioValidationError",
    "FasterWhisperSTTService",
    "TranscriptionResult",
    "TranscriptionSegment",
]
