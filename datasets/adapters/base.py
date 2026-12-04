"""Base dataset adapter interface, explicit UTC timestamp normalization, and ASR boundary."""

from abc import ABC, abstractmethod
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from voiceguard.schemas.events import TranscriptEventIn


def normalize_utc_timestamp(raw: str | datetime) -> datetime:
    """Parse ISO-8601 timestamp and normalize to UTC; naive timestamps are treated as UTC."""
    dt = raw if isinstance(raw, datetime) else datetime.fromisoformat(str(raw))
    if dt.tzinfo is None:
        return dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC)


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

    def classify_labels(self, raw_labels: list[str]) -> tuple[list[str], list[str]]:
        """Return (mapped_policy_ids, unmapped_raw_labels) cleanly without guessing."""
        mapped: list[str] = []
        unmapped: list[str] = []
        for lbl in raw_labels:
            cleaned = str(lbl).strip()
            if not cleaned or cleaned.lower() in ("compliant", "safe"):
                continue
            pols = self.map_label_to_policies(cleaned)
            if pols:
                for p in pols:
                    if p not in mapped:
                        mapped.append(p)
            else:
                unmapped.append(cleaned)
        return mapped, unmapped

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
