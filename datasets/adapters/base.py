"""Base dataset adapter interface and ASR-to-transcript boundary."""

from abc import ABC, abstractmethod
from collections.abc import Iterable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from voiceguard.schemas.events import TranscriptEventIn


@dataclass(frozen=True)
class DatasetGovernanceNote:
    dataset_name: str
    license_check_required: bool
    access_notes: str
    supported_modalities: tuple[str, ...]


class DatasetAdapter(ABC):
    """Abstract normalizer mapping external conversation records into TranscriptEventIn."""

    governance: DatasetGovernanceNote

    @abstractmethod
    def map_label_to_policies(self, raw_label: str) -> list[str]:
        """Map dataset-specific annotation labels to VoiceGuard prototype policy IDs."""

    @abstractmethod
    def normalize_record(self, record: dict[str, Any]) -> list[TranscriptEventIn]:
        """Convert one raw dataset conversation record into ordered TranscriptEventIn events."""

    def load_jsonl(self, path: str | Path) -> Iterable[TranscriptEventIn]:
        """Stream normalized events from a locally supplied JSONL file (never auto-downloads)."""
        import json

        file_path = Path(path)
        if not file_path.exists():
            raise FileNotFoundError(
                f"Local dataset file '{file_path}' not found. VoiceGuard never auto-downloads datasets."
            )
        with file_path.open("r", encoding="utf-8") as fh:
            for line in fh:
                stripped = line.strip()
                if not stripped:
                    continue
                yield from self.normalize_record(json.loads(stripped))
