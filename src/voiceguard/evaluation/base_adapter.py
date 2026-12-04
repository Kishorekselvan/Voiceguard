"""Common normalized evaluation sample schema, label mapping metadata, and streaming adapter base."""

import csv
import json
from abc import ABC, abstractmethod
from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Literal

from compression import zstd
from pydantic import BaseModel, Field

from voiceguard.schemas.events import Speaker


class LabelMappingEntry(BaseModel):
    """Documents how an external dataset label maps to VoiceGuard policies or categories."""

    original_label: str
    mapped_policies: list[str] = Field(default_factory=list)
    mapped_category: str = "unmapped"
    rationale: str
    equivalence: Literal["exact", "approximate", "unsupported"]
    suitable_for_pr: bool = False


class NormalizedTurn(BaseModel):
    """Single ordered turn inside a normalized evaluation sample."""

    event_id: str
    sequence_number: int = Field(..., ge=1)
    speaker: Speaker
    text: str
    timestamp: datetime = Field(default_factory=lambda: datetime.now(UTC))
    start_seconds: float | None = None
    end_seconds: float | None = None
    metadata: dict[str, Any] = Field(default_factory=dict)


class NormalizedEvalSample(BaseModel):
    """Common evaluation representation supporting both transcript and audio datasets."""

    sample_id: str
    dataset_name: str
    conversation_id: str
    event_id: str
    speaker: str = "unknown"
    transcript: str
    timestamp: datetime = Field(default_factory=lambda: datetime.now(UTC))
    audio_path: str | None = None
    ground_truth_violation: bool | None = None
    ground_truth_labels: list[str] = Field(default_factory=list)
    mapped_policies: list[str] = Field(default_factory=list)
    unmapped_labels: list[str] = Field(default_factory=list)
    ground_truth_severity: str | None = None
    turns: list[NormalizedTurn] = Field(default_factory=list)
    metadata: dict[str, Any] = Field(default_factory=dict)
    source_annotation: dict[str, Any] = Field(default_factory=dict)
    stt_error: str | None = None


class BaseEvalAdapter(ABC):
    """Base interface for offline evaluation adapters streaming from local raw datasets."""

    dataset_name: str
    dataset_version: str = "1.0"
    granularity: str = "conversation"

    @abstractmethod
    def label_mappings(self) -> list[LabelMappingEntry]:
        """Return explicit label mapping documentation for this dataset."""

    @abstractmethod
    def iter_raw_records(
        self,
        dataset_dir: str | Path,
        split: str | None = None,
        limit: int | None = None,
    ) -> Iterator[dict[str, Any]]:
        """Stream raw records from local disk without loading the full dataset into memory."""

    @abstractmethod
    def normalize_record(self, record: dict[str, Any], idx: int = 0) -> NormalizedEvalSample:
        """Convert one raw record into a NormalizedEvalSample (preserving source annotations)."""

    def iter_samples(
        self,
        dataset_dir: str | Path,
        split: str | None = None,
        limit: int | None = None,
    ) -> Iterator[tuple[int, NormalizedEvalSample | None, str | None]]:
        """Yield (index, sample_or_none, error_or_none) for resilient batch evaluation."""
        for idx, raw in enumerate(self.iter_raw_records(dataset_dir, split=split, limit=limit)):
            try:
                yield idx, self.normalize_record(raw, idx=idx), None
            except Exception as exc:  # noqa: BLE001
                yield idx, None, str(exc)

    @staticmethod
    def stream_parquet(path: Path, batch_size: int = 64, limit: int | None = None) -> Iterator[dict[str, Any]]:
        import pyarrow.parquet as pq

        pf = pq.ParquetFile(path)
        yielded = 0
        for batch in pf.iter_batches(batch_size=batch_size):
            for row in batch.to_pylist():
                yield row
                yielded += 1
                if limit is not None and yielded >= limit:
                    return

    @staticmethod
    def stream_jsonl_zst(path: Path, limit: int | None = None) -> Iterator[dict[str, Any]]:
        yielded = 0
        with zstd.open(path, "rt", encoding="utf-8") as fh:
            for line in fh:
                stripped = line.strip()
                if not stripped:
                    continue
                yield json.loads(stripped)
                yielded += 1
                if limit is not None and yielded >= limit:
                    return

    @staticmethod
    def stream_jsonl(path: Path, limit: int | None = None) -> Iterator[dict[str, Any]]:
        yielded = 0
        with path.open("r", encoding="utf-8") as fh:
            for line in fh:
                stripped = line.strip()
                if not stripped:
                    continue
                yield json.loads(stripped)
                yielded += 1
                if limit is not None and yielded >= limit:
                    return

    @staticmethod
    def stream_csv(path: Path, limit: int | None = None) -> Iterator[dict[str, Any]]:
        yielded = 0
        with path.open("r", encoding="utf-8", newline="") as fh:
            reader = csv.DictReader(fh)
            for row in reader:
                yield dict(row)
                yielded += 1
                if limit is not None and yielded >= limit:
                    return
