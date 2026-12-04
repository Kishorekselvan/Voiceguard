"""Offline evaluation adapter for INSURE-Dial parquet and JSONL dialogue records."""

from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from voiceguard.evaluation.base_adapter import (
    BaseEvalAdapter,
    LabelMappingEntry,
    NormalizedEvalSample,
    NormalizedTurn,
)
from voiceguard.schemas.events import Speaker


class InsureDialAdapter(BaseEvalAdapter):
    """Normalizes INSURE-Dial parquet (`script` + `annotation`) and synthetic JSON records."""

    dataset_name = "insure_dial"
    dataset_version = "eacl-2026"
    granularity = "conversation"

    def label_mappings(self) -> list[LabelMappingEntry]:
        return [
            LabelMappingEntry(
                original_label="patient_info.verification_missing",
                mapped_policies=["P03"],
                mapped_category="kyc_verification",
                rationale=(
                    "patient_info.required=true without user_asked_details or assistant_provided_details "
                    "indicates unverified account/coverage disclosure."
                ),
                equivalence="approximate",
                suitable_for_pr=True,
            ),
            LabelMappingEntry(
                original_label="patient_info.verified",
                mapped_policies=[],
                mapped_category="compliant_verification",
                rationale="Patient details requested and provided during verification phase.",
                equivalence="approximate",
                suitable_for_pr=True,
            ),
            LabelMappingEntry(
                original_label="coverage_check / drugs / greeting / ivr",
                mapped_policies=[],
                mapped_category="procedural_phase_annotation",
                rationale=(
                    "Healthcare pharmacy-benefit phase annotations without a direct P01-P07 policy equivalent."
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
        data_dir = root / "data" if (root / "data").is_dir() else root
        pattern = f"{split}-*.parquet" if split else "*.parquet"
        files = sorted(data_dir.glob(pattern))
        if not files:
            files = sorted(data_dir.glob("*.jsonl"))
        remaining = limit
        for f in files:
            if f.suffix == ".parquet":
                for row in self.stream_parquet(f, limit=remaining):
                    row["_source_file"] = f.name
                    yield row
                    if remaining is not None:
                        remaining -= 1
                        if remaining <= 0:
                            return
            elif f.suffix == ".jsonl":
                for row in self.stream_jsonl(f, limit=remaining):
                    row["_source_file"] = f.name
                    yield row
                    if remaining is not None:
                        remaining -= 1
                        if remaining <= 0:
                            return

    def normalize_record(self, record: dict[str, Any], idx: int = 0) -> NormalizedEvalSample:
        base_ts = datetime(2026, 12, 4, 0, 0, 0, tzinfo=UTC)
        source_file = str(record.get("_source_file", "insure_dial"))
        conv_id = str(record.get("dialogue_id") or f"insure-{source_file}-{idx}")

        script = record.get("script") or record.get("utterances") or []
        if not isinstance(script, list) or not script:
            raise ValueError(f"Record '{conv_id}' has empty or invalid script/utterances.")

        turns: list[NormalizedTurn] = []
        for t_idx, item in enumerate(script, start=1):
            role_raw = str(item.get("role") or item.get("speaker") or "user").lower()
            speaker = (
                Speaker.AGENT if role_raw in ("assistant", "agent", "insurer", "advisor") else Speaker.CUSTOMER
            )
            text = str(item.get("content") if "content" in item else item.get("text", "")).strip()
            if not text:
                continue
            turns.append(
                NormalizedTurn(
                    event_id=f"{conv_id}-t{t_idx}",
                    sequence_number=len(turns) + 1,
                    speaker=speaker,
                    text=text,
                    timestamp=base_ts + timedelta(seconds=t_idx * 3),
                    metadata={"turn_index": item.get("turn", t_idx - 1)},
                )
            )
        if not turns:
            raise ValueError(f"Record '{conv_id}' produced zero non-empty turns.")

        annotation = record.get("annotation") or {}
        gt_labels: list[str] = []
        mapped_policies: list[str] = []
        unmapped_labels: list[str] = []
        gt_violation: bool | None = None

        patient_info = annotation.get("patient_info") if isinstance(annotation, dict) else None
        if isinstance(patient_info, dict):
            req = bool(patient_info.get("required", False))
            asked = bool(patient_info.get("user_asked_details", False))
            provided = bool(patient_info.get("assistant_provided_details", False))
            if req and (not asked or not provided):
                gt_labels.append("patient_info.verification_missing")
                mapped_policies.append("P03")
                gt_violation = True
            else:
                gt_labels.append("patient_info.verified")
                gt_violation = False

        if isinstance(annotation, dict):
            for phase in ("ivr", "greeting", "coverage_check", "drugs", "agent_interaction"):
                if phase in annotation:
                    unmapped_labels.append(f"phase:{phase}")

        full_text = "\n".join(f"{t.speaker.value}: {t.text}" for t in turns)
        return NormalizedEvalSample(
            sample_id=conv_id,
            dataset_name=self.dataset_name,
            conversation_id=conv_id,
            event_id=turns[-1].event_id,
            speaker="multi",
            transcript=full_text,
            timestamp=base_ts,
            ground_truth_violation=gt_violation,
            ground_truth_labels=gt_labels,
            mapped_policies=mapped_policies,
            unmapped_labels=unmapped_labels,
            ground_truth_severity="HIGH" if "P03" in mapped_policies else None,
            turns=turns,
            metadata={"source_file": source_file, "turn_count": len(turns)},
            source_annotation=annotation if isinstance(annotation, dict) else {},
        )
