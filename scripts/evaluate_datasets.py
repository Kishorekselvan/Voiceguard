"""CLI for running isolated offline VoiceGuard dataset evaluations."""

import argparse
import json
import sys
from pathlib import Path

from voiceguard.config import Settings
from voiceguard.evaluation.adapters import ICFDAdapter, InsureDialAdapter, NemotronAudioAdapter
from voiceguard.evaluation.evaluation_runner import OfflineEvaluationRunner
from voiceguard.evaluation.report_generator import write_evaluation_reports
from voiceguard.policies.registry import load_policy_bundle
from voiceguard.stt.service import FasterWhisperSTTService


def main() -> int:
    parser = argparse.ArgumentParser(description="VoiceGuard Offline Dataset Evaluation CLI")
    parser.add_argument(
        "--dataset",
        choices=["insure_dial", "icfd_31k", "nemotron_audio_safety", "all"],
        required=True,
    )
    parser.add_argument("--mode", choices=["rules", "ai", "hybrid"], default="hybrid")
    parser.add_argument("--limit", type=int, default=None)
    parser.add_argument("--batch-size", type=int, default=16)
    parser.add_argument("--split", type=str, default=None)
    parser.add_argument("--output-dir", type=str, default="artifacts/evaluation_reports")
    parser.add_argument("--raw-dir", type=str, default="datasets/raw")
    parser.add_argument("--policy-file", type=str, default="policies/policies.yaml")
    parser.add_argument("--use-stt", action="store_true", help="Transcribe Nemotron audio via faster-whisper")
    parser.add_argument("--disable-ai", action="store_true", help="Run without invoking local Ollama")
    args = parser.parse_args()

    settings = Settings(
        ollama_base_url="http://127.0.0.1:11434",
        ai_required=not args.disable_ai and args.mode != "rules",
        ai_enabled=not args.disable_ai and args.mode != "rules",
        guard_required_for_safety=not args.disable_ai and args.mode != "rules",
    )
    bundle = load_policy_bundle(Path(args.policy_file))
    runner = OfflineEvaluationRunner(bundle=bundle, settings=settings)

    stt_service = FasterWhisperSTTService(settings) if args.use_stt else None
    targets = (
        ["insure_dial", "icfd_31k", "nemotron_audio_safety"]
        if args.dataset == "all"
        else [args.dataset]
    )

    summary: list[dict[str, object]] = []
    for ds_name in targets:
        ds_dir = Path(args.raw_dir) / ds_name
        if ds_name == "insure_dial":
            adapter = InsureDialAdapter()
        elif ds_name == "icfd_31k":
            adapter = ICFDAdapter()
        else:
            adapter = NemotronAudioAdapter(stt_service=stt_service, use_stt=args.use_stt)

        result = runner.run(
            adapter=adapter,
            dataset_dir=ds_dir,
            mode=args.mode,  # type: ignore[arg-type]
            split=args.split,
            limit=args.limit,
            batch_size=args.batch_size,
        )
        paths = write_evaluation_reports(result, output_dir=args.output_dir)
        summary.append(
            {
                "dataset": ds_name,
                "mode": args.mode,
                "evaluated": result.metrics.evaluated_samples,
                "skipped_invalid": result.metrics.skipped_invalid_samples,
                "precision": result.metrics.precision,
                "recall": result.metrics.recall,
                "f1_score": result.metrics.f1_score,
                "reports": {k: str(v) for k, v in paths.items()},
            }
        )

    print(json.dumps({"status": "completed", "results": summary}, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
