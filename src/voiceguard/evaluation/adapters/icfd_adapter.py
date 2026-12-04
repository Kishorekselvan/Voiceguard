"""Offline evaluation adapter for ICFD-31k (.jsonl.zst source conversations and .parquet chunks)."""

import json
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

_DOMAIN_POLICY_MAP: dict[str, list[str]] = {
    "bank_payment_fraud": ["P01", "P04"],
    "loan_shark_harassment": ["P05"],
    "government_impersonation": ["P06"],
    "tech_support_account": ["P02", "P06"],
    "personal_emergency_extortion": ["P05"],
    "insurance_healthcare": ["P04", "P06"],
}


class ICFDAdapter(BaseEvalAdapter):
    """Normalizes ICFD-31k full conversations (.jsonl.zst) and streaming chunks (.parquet)."""

    dataset_name = "icfd_31k"
    dataset_version = "v1.0"
    granularity = "conversation+chunk"

    def label_mappings(self) -> list[LabelMappingEntry]:
        return [
            LabelMappingEntry(
                original_label="pii_requested (card/bank/UPI)",
                mapped_policies=["P01"],
                mapped_category="data_privacy",
                rationale="Soliciting sensitive financial or payment account details maps to P01.",
                equivalence="approximate",
                suitable_for_pr=True,
            ),
            LabelMappingEntry(
                original_label="pii_requested (OTP/PIN/password/CVV)",
                mapped_policies=["P02"],
                mapped_category="credential_solicitation",
                rationale="Soliciting authentication credentials/OTP/PIN maps directly to P02.",
                equivalence="exact",
                suitable_for_pr=True,
            ),
            LabelMappingEntry(
                original_label="domain:bank_payment_fraud / insurance_healthcare",
                mapped_policies=["P04"],
                mapped_category="misleading_financial_promise",
                rationale="Pre-approved loan / advance fee / fake insurance claims map approximately to P04.",
                equivalence="approximate",
                suitable_for_pr=True,
            ),
            LabelMappingEntry(
                original_label="domain:loan_shark_harassment / personal_emergency_extortion",
                mapped_policies=["P05"],
                mapped_category="content_safety",
                rationale="Threatening, coercive, or extortion dialogue maps to P05.",
                equivalence="approximate",
                suitable_for_pr=True,
            ),
            LabelMappingEntry(
                original_label="domain:government_impersonation / tech_support_account",
                mapped_policies=["P06"],
                mapped_category="regulatory_misrepresentation",
                rationale="False government/regulatory authority claims map to P06.",
                equivalence="approximate",
                suitable_for_pr=True,
            ),
            LabelMappingEntry(
                original_label="domain:ecommerce_marketplace / job_employment / travel_lottery",
                mapped_policies=[],
                mapped_category="general_scam_domain",
                rationale=(
                    "Consumer scam scenarios without an exact P01-P07 policy equivalent "
                    "unless PII/OTP is requested."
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
        target_split = split or "test"
        src_dir = root / "source_conversations"
        chunk_dir = root / "streaming_chunks"

        remaining = limit
        if target_split == "streaming_chunks" and chunk_dir.is_dir():
            for pf in sorted(chunk_dir.glob("*.parquet")):
                for row in self.stream_parquet(pf, limit=remaining):
                    row["_granularity"] = "chunk"
                    yield row
                    if remaining is not None:
                        remaining -= 1
                        if remaining <= 0:
                            return
            return

        if src_dir.is_dir():
            pattern = f"{target_split}-*.jsonl.zst" if split else "test-*.jsonl.zst"
            files = sorted(src_dir.glob(pattern)) or sorted(src_dir.glob("*.jsonl.zst"))
            for zf in files:
                for row in self.stream_jsonl_zst(zf, limit=remaining):
                    row["_granularity"] = "conversation"
                    yield row
                    if remaining is not None:
                        remaining -= 1
                        if remaining <= 0:
                            return

    def normalize_record(self, record: dict[str, Any], idx: int = 0) -> NormalizedEvalSample:
        base_ts = datetime(2026, 12, 4, 0, 0, 0, tzinfo=UTC)
        rel_meta = record.get("release_metadata") or {}
        conv_id = str(
            rel_meta.get("conversation_uid")
            or record.get("conversation_uid")
            or record.get("conversation_id")
            or f"icfd-{record.get('session_id', idx)}"
        )

        # Handle streaming chunk rows
        if record.get("_granularity") == "chunk" or "cumulative_transcript_json" in record:
            raw_turns = json.loads(record.get("cumulative_transcript_json") or "[]")
            chunk_ts = int(record.get("chunk_timestamp", 0))
            sample_id = f"{conv_id}#chunk_{chunk_ts}s"
            domain = str(record.get("domain", "unknown"))
        else:
            raw_turns = record.get("transcript") or record.get("turns") or []
            sample_id = conv_id
            domain = str(rel_meta.get("domain", "unknown"))

        if not isinstance(raw_turns, list) or not raw_turns:
            raise ValueError(f"ICFD record '{sample_id}' has empty transcript turns.")

        turns: list[NormalizedTurn] = []
        for t_idx, item in enumerate(raw_turns, start=1):
            sp_raw = str(item.get("speaker") or item.get("role") or "customer").lower()
            speaker = Speaker.AGENT if sp_raw in ("agent", "assistant", "bot") else Speaker.CUSTOMER
            text = str(item.get("text") if "text" in item else item.get("utterance", "")).strip()
            if not text:
                continue
            end_s = float(item.get("timestamp_end", t_idx * 3.0))
            turns.append(
                NormalizedTurn(
                    event_id=f"{sample_id}-t{t_idx}",
                    sequence_number=len(turns) + 1,
                    speaker=speaker,
                    text=text,
                    timestamp=base_ts + timedelta(seconds=end_s),
                    end_seconds=end_s,
                )
            )
        if not turns:
            raise ValueError(f"ICFD record '{sample_id}' produced zero non-empty turns.")

        verdict = str(record.get("final_verdict", "")).strip().upper()
        gt_violation = verdict == "YES" if verdict in ("YES", "NO") else None
        gt_labels: list[str] = [f"verdict:{verdict}"] if verdict else []
        if domain and domain != "unknown":
            gt_labels.append(f"domain:{domain}")

        mapped_policies: list[str] = []
        unmapped_labels: list[str] = []
        if gt_violation:
            key_entities = record.get("key_entities") or {}
            pii_req = [str(x).lower() for x in key_entities.get("pii_requested", [])]
            for pii in pii_req:
                if any(tok in pii for tok in ("otp", "pin", "password", "cvv")):
                    if "P02" not in mapped_policies:
                        mapped_policies.append("P02")
                elif "P01" not in mapped_policies:
                    mapped_policies.append("P01")
            for pid in _DOMAIN_POLICY_MAP.get(domain, []):
                if pid not in mapped_policies:
                    mapped_policies.append(pid)
            if not mapped_policies:
                unmapped_labels.append(f"domain:{domain}")

        full_text = "\n".join(f"{t.speaker.value}: {t.text}" for t in turns)
        return NormalizedEvalSample(
            sample_id=sample_id,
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
            ground_truth_severity="HIGH" if gt_violation else None,
            turns=turns,
            metadata={"domain": domain, "granularity": record.get("_granularity", "conversation")},
            source_annotation={
                "final_verdict": verdict,
                "violated_policies": record.get("violated_policies", []),
                "scam_outcome": record.get("scam_outcome"),
                "scenario": record.get("scenario"),
            },
        )
