"""JSON, CSV, and Markdown report generation for offline dataset evaluations."""

import csv
import json
from pathlib import Path

from voiceguard.evaluation.evaluation_runner import OfflineEvaluationResult


def write_evaluation_reports(
    result: OfflineEvaluationResult,
    output_dir: str | Path = "artifacts/evaluation_reports",
) -> dict[str, Path]:
    """Persist JSON, CSV, and Markdown evaluation reports under output_dir."""
    out_path = Path(output_dir)
    out_path.mkdir(parents=True, exist_ok=True)
    stem = f"{result.dataset_name}_{result.mode}"

    json_path = out_path / f"{stem}_report.json"
    csv_path = out_path / f"{stem}_predictions.csv"
    md_path = out_path / f"{stem}_report.md"

    json_path.write_text(result.model_dump_json(indent=2), encoding="utf-8")

    with csv_path.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(
            fh,
            fieldnames=[
                "sample_id",
                "dataset_name",
                "conversation_id",
                "ground_truth_violation",
                "predicted_violation",
                "predicted_status",
                "ground_truth_policies",
                "predicted_policies",
                "unmapped_labels",
                "ai_status",
                "guard_status",
                "stt_error",
                "error",
            ],
        )
        writer.writeheader()
        for pred in result.predictions:
            writer.writerow(
                {
                    "sample_id": pred.sample_id,
                    "dataset_name": pred.dataset_name,
                    "conversation_id": pred.conversation_id,
                    "ground_truth_violation": pred.ground_truth_violation,
                    "predicted_violation": pred.predicted_violation,
                    "predicted_status": pred.predicted_status,
                    "ground_truth_policies": ";".join(pred.ground_truth_policies),
                    "predicted_policies": ";".join(pred.predicted_policies),
                    "unmapped_labels": ";".join(pred.unmapped_labels),
                    "ai_status": pred.ai_status,
                    "guard_status": pred.guard_status or "",
                    "stt_error": pred.stt_error or "",
                    "error": pred.error or "",
                }
            )

    m = result.metrics
    lines = [
        f"# VoiceGuard Offline Evaluation Report: `{result.dataset_name}` (`{result.mode}`)",
        "",
        f"- **Dataset / Version**: `{result.dataset_name}` (`{result.dataset_version}`)",
        f"- **Evaluated At (UTC)**: `{result.evaluated_at_utc}`",
        f"- **Policy Bundle Version**: `{result.policy_bundle_version}`",
        f"- **Models**: context=`{result.ai_context_model}`, guard=`{result.ai_guard_model}`",
        f"- **Samples**: evaluated=`{m.evaluated_samples}`, skipped_invalid=`{m.skipped_invalid_samples}`, "
        f"unannotated=`{m.unannotated_samples}`, inconclusive=`{m.inconclusive_samples}`, "
        f"stt_errors=`{m.stt_error_samples}`",
        f"- **Configuration**: `{json.dumps(result.config)}`",
        "",
        "## Binary Compliance Metrics",
        "",
        "| Metric | Value |",
        "|---|---:|",
        (
            f"| TP / FP / TN / FN | `{m.true_positives} / {m.false_positives} / "
            f"{m.true_negatives} / {m.false_negatives}` |"
        ),
        f"| Precision | `{m.precision}` |",
        f"| Recall | `{m.recall}` |",
        f"| F1-Score | `{m.f1_score}` |",
        f"| Accuracy | `{m.accuracy}` |",
        f"| Specificity | `{m.specificity}` |",
        f"| FPR / FNR | `{m.false_positive_rate}` / `{m.false_negative_rate}` |",
        "",
        "## Multilabel Policy Averages",
        "",
        "| Average | Precision | Recall | F1-Score |",
        "|---|---:|---:|---:|",
        f"| Micro | `{m.micro_precision}` | `{m.micro_recall}` | `{m.micro_f1}` |",
        f"| Macro | `{m.macro_precision}` | `{m.macro_recall}` | `{m.macro_f1}` |",
        f"| Weighted | `{m.weighted_precision}` | `{m.weighted_recall}` | `{m.weighted_f1}` |",
        "",
        "## Per-Policy Performance",
        "",
        "| Policy ID | Support | TP | FP | FN | Precision | Recall | F1 |",
        "|---|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for pid, detail in m.per_policy_metrics.items():
        lines.append(
            f"| `{pid}` | {detail.support} | {detail.tp} | {detail.fp} | {detail.fn} | "
            f"{detail.precision} | {detail.recall} | {detail.f1_score} |"
        )
    if m.unmapped_label_counts:
        lines.extend(["", "## Unmapped / Unsupported Labels (Reported Separately)", ""])
        for lbl, cnt in sorted(m.unmapped_label_counts.items()):
            lines.append(f"- `{lbl}`: {cnt}")
    if result.errors:
        lines.extend(["", "## Errors & Skipped Records", ""])
        for err in result.errors[:25]:
            lines.append(f"- {err}")

    md_path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return {"json": json_path, "csv": csv_path, "markdown": md_path}
