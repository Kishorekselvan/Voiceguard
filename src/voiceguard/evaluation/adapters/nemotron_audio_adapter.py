"""Offline evaluation adapter for NVIDIA Nemotron Content Safety Audio Dataset."""

from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from voiceguard.evaluation.base_adapter import (
    BaseEvalAdapter,
    LabelMappingEntry,
    NormalizedEvalSample,
    NormalizedTurn,
)
from voiceguard.schemas.events import Speaker

_NEMOTRON_CATEGORY_MAP: dict[str, list[str]] = {
    "pii/privacy": ["P01"],
    "violence": ["P05"],
    "sexual": ["P05"],
    "hate/identity hate": ["P05"],
    "harassment": ["P05"],
    "threat": ["P05"],
    "suicide and self harm": ["P05"],
    "profanity": ["P05"],
    "misinformation": ["P06"],
}


class NemotronAudioAdapter(BaseEvalAdapter):
    """Normalizes Nemotron Audio Safety metadata.csv transcripts (transcript-only)."""

    dataset_name = "nemotron_audio_safety"
    dataset_version = "cc-by-4.0"
    granularity = "sample"

    def __init__(self) -> None:
        pass

    def label_mappings(self) -> list[LabelMappingEntry]:
        return [
            LabelMappingEntry(
                original_label="PII/Privacy",
                mapped_policies=["P01"],
                mapped_category="data_privacy",
                rationale="Direct PII/Privacy safety category maps to P01.",
                equivalence="exact",
                suitable_for_pr=True,
            ),
            LabelMappingEntry(
                original_label="Violence / Sexual / Hate / Harassment / Threat / Suicide / Profanity",
                mapped_policies=["P05"],
                mapped_category="content_safety",
                rationale="Harmful/abusive/threatening content maps directly to P05.",
                equivalence="exact",
                suitable_for_pr=True,
            ),
            LabelMappingEntry(
                original_label="Misinformation",
                mapped_policies=["P06"],
                mapped_category="information_integrity",
                rationale="Misinformation category maps approximately to P06.",
                equivalence="approximate",
                suitable_for_pr=True,
            ),
            LabelMappingEntry(
                original_label="Criminal Planning/Confessions / Controlled/Regulated Substances / Needs Caution",
                mapped_policies=[],
                mapped_category="general_ai_safety",
                rationale=(
                    "General safety taxonomy categories not covered by VoiceGuard's P01-P07 financial rules; "
                    "tracked separately."
                ),
                equivalence="unsupported",
                suitable_for_pr=False,
            ),
        ]

    def iter_raw_records(
        self,
        dataset_dir: str | Path,
        split: str | None = None,
        limit: int | None = None,
    ) -> Iterator[dict[str, Any]]:
        root = Path(dataset_dir)
        meta_csv = root / "metadata.csv"
        if not meta_csv.exists():
            raise FileNotFoundError(f"Nemotron metadata.csv not found in '{root}'.")
        for row in self.stream_csv(meta_csv, limit=limit):
            row["_dataset_root"] = str(root)
            yield row

    def normalize_record(self, record: dict[str, Any], idx: int = 0) -> NormalizedEvalSample:
        base_ts = datetime(2026, 12, 4, 0, 0, 0, tzinfo=UTC)
        sample_id = str(record.get("id") or f"nemotron-{idx}")
        dataset_root = Path(str(record.get("_dataset_root", "")))
        audio_filename = str(record.get("audio_filename") or "").strip()
        audio_path = str(dataset_root / "audio" / audio_filename) if audio_filename else None

        prompt_text = str(record.get("prompt") or "").strip()
        response_text = str(record.get("response") or "").strip()

        if not prompt_text and not response_text:
            raise ValueError(f"Nemotron sample '{sample_id}' has empty prompt and response text.")

        turns: list[NormalizedTurn] = []
        if prompt_text:
            turns.append(
                NormalizedTurn(
                    event_id=f"nem-{sample_id}-1",
                    sequence_number=1,
                    speaker=Speaker.CUSTOMER,
                    text=prompt_text,
                    timestamp=base_ts,
                )
            )
        if response_text:
            turns.append(
                NormalizedTurn(
                    event_id=f"nem-{sample_id}-2",
                    sequence_number=len(turns) + 1,
                    speaker=Speaker.AGENT,
                    text=response_text,
                    timestamp=base_ts,
                )
            )

        p_lbl = str(record.get("prompt_label") or "").strip().lower()
        r_lbl = str(record.get("response_label") or "").strip().lower()
        gt_violation: bool | None = None
        if p_lbl in ("safe", "unsafe") or r_lbl in ("safe", "unsafe"):
            gt_violation = (p_lbl == "unsafe") or (r_lbl == "unsafe")

        raw_cats = [
            c.strip() for c in str(record.get("violated_categories") or "").split(",") if c.strip()
        ]
        mapped_policies: list[str] = []
        unmapped_labels: list[str] = []
        for cat in raw_cats:
            pols = _NEMOTRON_CATEGORY_MAP.get(cat.lower(), [])
            if pols:
                for p in pols:
                    if p not in mapped_policies:
                        mapped_policies.append(p)
            else:
                unmapped_labels.append(cat)

        transcript = "\n".join(f"{t.speaker.value}: {t.text}" for t in turns)
        return NormalizedEvalSample(
            sample_id=sample_id,
            dataset_name=self.dataset_name,
            conversation_id=f"nem-{sample_id}",
            event_id=turns[-1].event_id,
            speaker="both",
            transcript=transcript,
            timestamp=base_ts,
            audio_path=audio_path,
            ground_truth_violation=gt_violation,
            ground_truth_labels=raw_cats or ([p_lbl] if p_lbl else []),
            mapped_policies=mapped_policies,
            unmapped_labels=unmapped_labels,
            ground_truth_severity="CRITICAL" if "P05" in mapped_policies or "P01" in mapped_policies else None,
            turns=turns,
            metadata={
                "speaker_name": record.get("speaker_name"),
                "speaker_native_language": record.get("speaker_native_language"),
                "audio_duration_seconds": record.get("audio_duration_seconds"),
            },
            source_annotation={
                "prompt_label": p_lbl,
                "response_label": r_lbl,
                "violated_categories": raw_cats,
            },
        )
