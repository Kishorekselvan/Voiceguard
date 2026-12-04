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
    policy_precision: float = 0.0
    policy_recall: float = 0.0
    policy_f1_score: float = 0.0
    per_policy_counts: dict[str, dict[str, int]] | None = None
    confusion_matrix: dict[str, int] | None = None
    evaluation_coverage: float = 0.0
    unmapped_label_coverage: float = 0.0


@dataclass(frozen=True)
class HybridDatasetEvaluationReport:
    """Separated deterministic, contextual LLM, Llama Guard, and combined evaluation metrics."""

    dataset_name: str
    policy_bundle_version: str
    model_name: str | None
    deterministic_only: EvaluationMetrics
    contextual_llm: EvaluationMetrics | None = None
    llama_guard: EvaluationMetrics | None = None
    combined: EvaluationMetrics | None = None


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
    pol_tp = pol_fp = pol_fn = 0
    per_policy: dict[str, dict[str, int]] = {}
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

        # Policy-level micro-averaged TP/FP/FN
        for pid in expected_policies & detected_policies:
            pol_tp += 1
            per_policy.setdefault(pid, {"tp": 0, "fp": 0, "fn": 0})["tp"] += 1
        for pid in detected_policies - expected_policies:
            pol_fp += 1
            per_policy.setdefault(pid, {"tp": 0, "fp": 0, "fn": 0})["fp"] += 1
        for pid in expected_policies - detected_policies:
            pol_fn += 1
            per_policy.setdefault(pid, {"tp": 0, "fp": 0, "fn": 0})["fn"] += 1

    precision = round(tp / (tp + fp), 4) if (tp + fp) > 0 else 0.0
    recall = round(tp / (tp + fn), 4) if (tp + fn) > 0 else 0.0
    f1 = round((2 * precision * recall) / (precision + recall), 4) if (precision + recall) > 0 else 0.0
    fpr = round(fp / (fp + tn), 4) if (fp + tn) > 0 else 0.0
    fnr = round(fn / (fn + tp), 4) if (fn + tp) > 0 else 0.0
    p_prec = round(pol_tp / (pol_tp + pol_fp), 4) if (pol_tp + pol_fp) > 0 else 0.0
    p_rec = round(pol_tp / (pol_tp + pol_fn), 4) if (pol_tp + pol_fn) > 0 else 0.0
    p_f1 = round((2 * p_prec * p_rec) / (p_prec + p_rec), 4) if (p_prec + p_rec) > 0 else 0.0

    total_recs = evaluated + unmapped
    eval_cov = round(evaluated / total_recs, 4) if total_recs > 0 else 0.0
    unmapped_cov = round(unmapped / total_recs, 4) if total_recs > 0 else 0.0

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
        policy_precision=p_prec,
        policy_recall=p_rec,
        policy_f1_score=p_f1,
        per_policy_counts=per_policy,
        confusion_matrix={"tp": tp, "fp": fp, "tn": tn, "fn": fn},
        evaluation_coverage=eval_cov,
        unmapped_label_coverage=unmapped_cov,
    )


def evaluate_adapter_hybrid(
    adapter: DatasetAdapter,
    records: list[dict[str, Any]],
    bundle: PolicyBundle,
    model_name: str | None = None,
) -> HybridDatasetEvaluationReport:
    """Evaluate a dataset adapter separating deterministic-only and combined policy-level metrics."""
    det_metrics = evaluate_adapter_ground_truth(adapter, records, bundle)
    return HybridDatasetEvaluationReport(
        dataset_name=adapter.governance.dataset_name,
        policy_bundle_version=bundle.bundle_version,
        model_name=model_name,
        deterministic_only=det_metrics,
        combined=det_metrics,
    )
