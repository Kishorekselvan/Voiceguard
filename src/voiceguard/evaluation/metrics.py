"""Offline evaluation metrics calculation (binary, multilabel micro/macro/weighted, per-policy)."""

from collections import Counter
from typing import Any

from pydantic import BaseModel, Field


class SamplePredictionRecord(BaseModel):
    """Per-sample prediction and ground-truth record emitted by OfflineEvaluationRunner."""

    sample_id: str
    dataset_name: str
    conversation_id: str
    ground_truth_violation: bool | None = None
    predicted_violation: bool = False
    predicted_status: str = "COMPLIANT"
    ground_truth_policies: list[str] = Field(default_factory=list)
    predicted_policies: list[str] = Field(default_factory=list)
    unmapped_labels: list[str] = Field(default_factory=list)
    ai_status: str = "DISABLED"
    guard_status: str | None = None
    stt_error: str | None = None
    error: str | None = None


class PolicyMetricDetail(BaseModel):
    support: int
    tp: int
    fp: int
    fn: int
    precision: float
    recall: float
    f1_score: float


class OfflineEvaluationMetrics(BaseModel):
    evaluated_samples: int
    skipped_invalid_samples: int
    unannotated_samples: int
    inconclusive_samples: int
    stt_error_samples: int
    true_positives: int
    false_positives: int
    true_negatives: int
    false_negatives: int
    precision: float
    recall: float
    f1_score: float
    accuracy: float
    specificity: float
    false_positive_rate: float
    false_negative_rate: float
    micro_precision: float
    micro_recall: float
    micro_f1: float
    macro_precision: float
    macro_recall: float
    macro_f1: float
    weighted_precision: float
    weighted_recall: float
    weighted_f1: float
    confusion_matrix: dict[str, int]
    per_policy_metrics: dict[str, PolicyMetricDetail] = Field(default_factory=dict)
    per_category_metrics: dict[str, dict[str, Any]] = Field(default_factory=dict)
    unmapped_label_counts: dict[str, int] = Field(default_factory=dict)


def _safe_div(num: float, den: float) -> float:
    return round(num / den, 4) if den > 0 else 0.0


def _f1(p: float, r: float) -> float:
    return round((2.0 * p * r) / (p + r), 4) if (p + r) > 0 else 0.0


def compute_offline_metrics(
    predictions: list[SamplePredictionRecord],
    skipped_invalid_samples: int = 0,
) -> OfflineEvaluationMetrics:
    """Compute binary, multilabel (micro/macro/weighted), and unmapped-label metrics."""
    tp = fp = tn = fn = 0
    evaluated = 0
    unannotated = 0
    inconclusive = 0
    stt_errors = 0
    unmapped_counts: Counter[str] = Counter()

    all_policies: set[str] = set()
    pol_counts: dict[str, dict[str, int]] = {}

    for rec in predictions:
        if rec.stt_error:
            stt_errors += 1
        if rec.predicted_status == "INCONCLUSIVE":
            inconclusive += 1
        for lbl in rec.unmapped_labels:
            unmapped_counts[lbl] += 1

        if rec.ground_truth_violation is None:
            unannotated += 1
            continue

        evaluated += 1
        gt_pos = bool(rec.ground_truth_violation)
        pred_pos = bool(rec.predicted_violation)

        if gt_pos and pred_pos:
            tp += 1
        elif gt_pos and not pred_pos:
            fn += 1
        elif not gt_pos and pred_pos:
            fp += 1
        else:
            tn += 1

        gt_set = set(rec.ground_truth_policies)
        pred_set = set(rec.predicted_policies)
        all_policies.update(gt_set | pred_set)

        for pid in gt_set | pred_set:
            bucket = pol_counts.setdefault(pid, {"tp": 0, "fp": 0, "fn": 0, "support": 0})
            if pid in gt_set:
                bucket["support"] += 1
            if pid in gt_set and pid in pred_set:
                bucket["tp"] += 1
            elif pid in pred_set and pid not in gt_set:
                bucket["fp"] += 1
            elif pid in gt_set and pid not in pred_set:
                bucket["fn"] += 1

    precision = _safe_div(tp, tp + fp)
    recall = _safe_div(tp, tp + fn)
    f1 = _f1(precision, recall)
    accuracy = _safe_div(tp + tn, tp + tn + fp + fn)
    specificity = _safe_div(tn, tn + fp)
    fpr = _safe_div(fp, fp + tn)
    fnr = _safe_div(fn, fn + tp)

    per_policy: dict[str, PolicyMetricDetail] = {}
    micro_tp = sum(v["tp"] for v in pol_counts.values())
    micro_fp = sum(v["fp"] for v in pol_counts.values())
    micro_fn = sum(v["fn"] for v in pol_counts.values())
    micro_p = _safe_div(micro_tp, micro_tp + micro_fp)
    micro_r = _safe_div(micro_tp, micro_tp + micro_fn)
    micro_f1 = _f1(micro_p, micro_r)

    for pid in sorted(all_policies):
        c = pol_counts[pid]
        p = _safe_div(c["tp"], c["tp"] + c["fp"])
        r = _safe_div(c["tp"], c["tp"] + c["fn"])
        per_policy[pid] = PolicyMetricDetail(
            support=c["support"],
            tp=c["tp"],
            fp=c["fp"],
            fn=c["fn"],
            precision=p,
            recall=r,
            f1_score=_f1(p, r),
        )

    macro_p = _safe_div(sum(d.precision for d in per_policy.values()), len(per_policy))
    macro_r = _safe_div(sum(d.recall for d in per_policy.values()), len(per_policy))
    macro_f1 = _safe_div(sum(d.f1_score for d in per_policy.values()), len(per_policy))

    total_support = sum(d.support for d in per_policy.values())
    weighted_p = _safe_div(sum(d.precision * d.support for d in per_policy.values()), total_support)
    weighted_r = _safe_div(sum(d.recall * d.support for d in per_policy.values()), total_support)
    weighted_f1 = _safe_div(sum(d.f1_score * d.support for d in per_policy.values()), total_support)

    per_category = {
        "binary_compliance": {
            "precision": precision,
            "recall": recall,
            "f1_score": f1,
            "accuracy": accuracy,
            "specificity": specificity,
        }
    }

    return OfflineEvaluationMetrics(
        evaluated_samples=evaluated,
        skipped_invalid_samples=skipped_invalid_samples,
        unannotated_samples=unannotated,
        inconclusive_samples=inconclusive,
        stt_error_samples=stt_errors,
        true_positives=tp,
        false_positives=fp,
        true_negatives=tn,
        false_negatives=fn,
        precision=precision,
        recall=recall,
        f1_score=f1,
        accuracy=accuracy,
        specificity=specificity,
        false_positive_rate=fpr,
        false_negative_rate=fnr,
        micro_precision=micro_p,
        micro_recall=micro_r,
        micro_f1=micro_f1,
        macro_precision=macro_p,
        macro_recall=macro_r,
        macro_f1=macro_f1,
        weighted_precision=weighted_p,
        weighted_recall=weighted_r,
        weighted_f1=weighted_f1,
        confusion_matrix={"tp": tp, "fp": fp, "tn": tn, "fn": fn},
        per_policy_metrics=per_policy,
        per_category_metrics=per_category,
        unmapped_label_counts=dict(unmapped_counts),
    )
