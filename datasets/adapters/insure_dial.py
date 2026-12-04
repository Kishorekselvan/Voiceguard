"""Adapter interface for INSURE-Dial insurance dialogue records."""

from datetime import timedelta
from typing import Any

from datasets.adapters.base import DatasetAdapter, DatasetGovernanceNote, normalize_utc_timestamp

from voiceguard.schemas.events import Speaker, TranscriptEventIn

_INSURE_LABEL_MAP: dict[str, list[str]] = {
    "unauthorized_disclosure": ["P01"],
    "otp_or_pin_solicitation": ["P02"],
    "missing_verification": ["P03"],
    "false_coverage_guarantee": ["P04", "P06"],
    "harassment": ["P05"],
    "unhandled_complaint": ["P07"],
    "compliant": [],
}


class InsureDialAdapter(DatasetAdapter):
    """Normalizer for locally provided INSURE-Dial formatted JSON/JSONL records."""

    governance = DatasetGovernanceNote(
        dataset_name="INSURE-Dial",
        license_check_required=True,
        access_notes="Inspect official INSURE-Dial license, domain definitions, and speaker tags before import.",
        supported_modalities=("text",),
    )

    def map_label_to_policies(self, raw_label: str) -> list[str]:
        return list(_INSURE_LABEL_MAP.get(raw_label.strip().lower(), []))

    def normalize_record(self, record: dict[str, Any]) -> list[TranscriptEventIn]:
        call_id = str(record["dialogue_id"])
        agent_id = str(record.get("representative_id", "insure-agent"))
        base_ts = normalize_utc_timestamp(record.get("timestamp", "2026-12-04T00:00:00+00:00"))
        utterances = record.get("utterances", [])

        events: list[TranscriptEventIn] = []
        for idx, utt in enumerate(utterances, start=1):
            sp_raw = str(utt.get("speaker", "policyholder")).lower()
            speaker = Speaker.AGENT if sp_raw in ("agent", "insurer", "advisor") else Speaker.CUSTOMER
            turn_label = str(utt.get("compliance_tag", "compliant"))
            mapped_policies, unmapped = self.classify_labels([turn_label])
            events.append(
                TranscriptEventIn(
                    event_id=f"insure-{call_id}-{idx}",
                    call_id=call_id,
                    agent_id=agent_id,
                    timestamp=base_ts + timedelta(seconds=idx * 3),
                    sequence_number=idx,
                    speaker=speaker,
                    text=str(utt["text"]),
                    metadata={
                        "dataset": "INSURE-Dial",
                        "raw_tag": turn_label,
                        "mapped_policies": mapped_policies,
                        "extensions": {"unmapped_labels": unmapped} if unmapped else {},
                    },
                )
            )
        return events
