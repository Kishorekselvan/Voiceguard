"""Adapter interface for NVIDIA Nemotron Content Safety Audio Dataset transcripts."""

from datetime import timedelta
from typing import Any

from datasets.adapters.base import DatasetAdapter, DatasetGovernanceNote, normalize_utc_timestamp

from voiceguard.schemas.events import AudioSegmentMetadata, Speaker, TranscriptEventIn

_NEMOTRON_SAFETY_MAP: dict[str, list[str]] = {
    "pii": ["P01"],
    "privacy": ["P01"],
    "threat": ["P05"],
    "harassment": ["P05"],
    "hate": ["P05"],
    "profanity": ["P05"],
    "fraud_or_deception": ["P06"],
    "safe": [],
}


class NemotronSafetyAudioAdapter(DatasetAdapter):
    """Normalizer for pre-transcribed metadata rows from Nemotron Content Safety Audio Dataset.

    NOTE: Audio decoding / ASR transcription is NOT executed automatically. This adapter expects
    already-transcribed text segments alongside optional AudioSegmentMetadata references.
    """

    governance = DatasetGovernanceNote(
        dataset_name="NVIDIA Nemotron Content Safety Audio Dataset",
        license_check_required=True,
        access_notes=(
            "Inspect NVIDIA dataset card, license terms, and safety taxonomy before importing real records. "
            "Do not commit audio files or restricted samples into Git."
        ),
        supported_modalities=("transcript_with_audio_reference",),
    )

    def map_label_to_policies(self, raw_label: str) -> list[str]:
        return list(_NEMOTRON_SAFETY_MAP.get(raw_label.strip().lower(), []))

    def normalize_record(self, record: dict[str, Any]) -> list[TranscriptEventIn]:
        call_id = str(record["sample_id"])
        agent_id = str(record.get("agent_id", "nemotron-speaker"))
        base_ts = normalize_utc_timestamp(record.get("recorded_at", "2026-12-04T00:00:00+00:00"))

        segments = record.get("segments") or [
            {
                "speaker": record.get("speaker", "agent"),
                "transcript": record["transcript"],
                "start_ms": 0,
                "end_ms": int(record.get("duration_ms", 3000)),
                "safety_labels": record.get("safety_labels", []),
            }
        ]

        events: list[TranscriptEventIn] = []
        for idx, seg in enumerate(segments, start=1):
            sp_raw = str(seg.get("speaker", "agent")).lower()
            speaker = Speaker.AGENT if sp_raw in ("agent", "assistant") else Speaker.CUSTOMER
            labels = [str(lbl) for lbl in seg.get("safety_labels", [])]
            mapped_policies, unmapped = self.classify_labels(labels)
            audio_ref = None
            if "audio_uri" in record:
                audio_ref = AudioSegmentMetadata(
                    call_id=call_id,
                    agent_id=agent_id,
                    audio_uri=str(record["audio_uri"]),
                    start_ms=int(seg.get("start_ms", 0)),
                    end_ms=max(1, int(seg.get("end_ms", 3000))),
                ).model_dump(mode="json")

            events.append(
                TranscriptEventIn(
                    event_id=f"nemotron-{call_id}-{idx}",
                    call_id=call_id,
                    agent_id=agent_id,
                    timestamp=base_ts + timedelta(milliseconds=int(seg.get("start_ms", idx * 3000))),
                    sequence_number=idx,
                    speaker=speaker,
                    text=str(seg["transcript"]),
                    metadata={
                        "dataset": "Nemotron-Content-Safety-Audio",
                        "mapped_policies": mapped_policies,
                        "audio_segment": audio_ref,
                        "extensions": {"unmapped_labels": unmapped} if unmapped else {},
                    },
                )
            )
        return events
