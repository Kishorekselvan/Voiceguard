"""Adapter interface for ICFD-31k style customer-agent financial dialogue records."""

from datetime import timedelta
from typing import Any

from datasets.adapters.base import DatasetAdapter, DatasetGovernanceNote, normalize_utc_timestamp

from voiceguard.schemas.events import Speaker, TranscriptEventIn

_ICFD_LABEL_MAP: dict[str, list[str]] = {
    "pii_leak": ["P01"],
    "credential_request": ["P02"],
    "kyc_skip": ["P03"],
    "misleading_promise": ["P04", "P06"],
    "abusive_language": ["P05"],
    "escalation_failure": ["P07"],
    "compliant": [],
}


class ICFD31kAdapter(DatasetAdapter):
    """Normalizer for locally provided ICFD-31k formatted JSON/JSONL dialogue records."""

    governance = DatasetGovernanceNote(
        dataset_name="ICFD-31k",
        license_check_required=True,
        access_notes="Inspect upstream dataset card, license terms, and schema before importing real files.",
        supported_modalities=("text",),
    )

    def map_label_to_policies(self, raw_label: str) -> list[str]:
        return list(_ICFD_LABEL_MAP.get(raw_label.strip().lower(), []))

    def normalize_record(self, record: dict[str, Any]) -> list[TranscriptEventIn]:
        call_id = str(record["conversation_id"])
        agent_id = str(record.get("agent_id", "icfd-agent"))
        base_ts = normalize_utc_timestamp(record.get("started_at", "2026-12-04T00:00:00+00:00"))
        turns = record.get("turns", [])
        dataset_labels = [str(x) for x in record.get("labels", [])]
        mapped_policies, unmapped_labels = self.classify_labels(dataset_labels)

        events: list[TranscriptEventIn] = []
        for idx, turn in enumerate(turns, start=1):
            role_raw = str(turn.get("role", "customer")).lower()
            speaker = Speaker.AGENT if role_raw in ("agent", "assistant", "bot") else Speaker.CUSTOMER
            ts = (
                normalize_utc_timestamp(turn["timestamp"])
                if "timestamp" in turn
                else base_ts + timedelta(seconds=idx * 3)
            )
            events.append(
                TranscriptEventIn(
                    event_id=f"icfd-{call_id}-{idx}",
                    call_id=call_id,
                    agent_id=agent_id,
                    timestamp=ts,
                    sequence_number=idx,
                    speaker=speaker,
                    text=str(turn["utterance"]),
                    metadata={
                        "dataset": "ICFD-31k",
                        "mapped_policies": mapped_policies,
                        "extensions": {"unmapped_labels": unmapped_labels} if unmapped_labels else {},
                    },
                )
            )
        return events
