"""Ground-truth compliance evaluation metrics for normalized dataset records."""

from dataclasses import dataclass
from typing import Any

from datasets.adapters.base import DatasetAdapter

from voiceguard.detection.engine import TranscriptTurn, evaluate_event_deterministically
from voiceguard.policies.registry import PolicyBundle


@dataclass(frozen=True)
class EvaluationMetrics:
    evaluated_records: int
    unmapped_records: int
    true_positives: int
    false_positives: int
    true_negatives: int
    false_negatives: int
    precision: float
    recall: float
    f1_score: float
    false_positive_rate: float
    false_negative_rate: float


def evaluate_adapter_ground_truth(
    adapter: DatasetAdapter,
    records: list[dict[str, Any]],
    bundle: PolicyBundle,
) -> EvaluationMetrics:
    """Compare deterministic detection outcomes against mapped dataset ground-truth labels.

    Records containing only unmapped/unsupported annotations are tracked separately in
    `unmapped_records` rather than being miscounted as compliant ground truth.
    """
    tp = fp = tn = fn = 0
    evaluated = 0
    unmapped = 0

    for record in records:
        events = adapter.normalize_record(record)
        if not events:
            continue

        expected_policies: set[str] = set()
        has_unmapped = False
        for ev in events:
            expected_policies.update(ev.metadata.get("mapped_policies", []))
            ext = ev.metadata.get("extensions", {})
            if isinstance(ext, dict) and ext.get("unmapped_labels"):
                has_unmapped = True

        if has_unmapped and not expected_policies:
            unmapped += 1
            continue

        evaluated += 1
        history: list[TranscriptTurn] = []
        detected_policies: set[str] = set()
        for ev in events:
            turn = TranscriptTurn(
                event_id=ev.event_id,
                call_id=ev.call_id,
                sequence_number=ev.sequence_number,
                speaker=ev.speaker,
                text=ev.text,
                timestamp=ev.timestamp,
                metadata=ev.metadata,
            )
            res = evaluate_event_deterministically(turn, history, bundle)
            detected_policies.update(f.policy_id for f in res.findings)
            history.append(turn)

        expected_violation = bool(expected_policies)
        detected_violation = (
            bool(detected_policies & expected_policies) if expected_violation else bool(detected_policies)
        )

        if expected_violation and detected_violation:
            tp += 1
        elif expected_violation and not detected_violation:
            fn += 1
        elif not expected_violation and detected_violation:
            fp += 1
        else:
            tn += 1

    precision = round(tp / (tp + fp), 4) if (tp + fp) > 0 else 0.0
    recall = round(tp / (tp + fn), 4) if (tp + fn) > 0 else 0.0
    f1 = round((2 * precision * recall) / (precision + recall), 4) if (precision + recall) > 0 else 0.0
    fpr = round(fp / (fp + tn), 4) if (fp + tn) > 0 else 0.0
    fnr = round(fn / (fn + tp), 4) if (fn + tp) > 0 else 0.0

    return EvaluationMetrics(
        evaluated_records=evaluated,
        unmapped_records=unmapped,
        true_positives=tp,
        false_positives=fp,
        true_negatives=tn,
        false_negatives=fn,
        precision=precision,
        recall=recall,
        f1_score=f1,
        false_positive_rate=fpr,
        false_negative_rate=fnr,
    )
