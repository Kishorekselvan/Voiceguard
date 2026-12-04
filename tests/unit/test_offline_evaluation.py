"""Unit tests for the isolated offline dataset evaluation pipeline, adapters, metrics, and reports."""

import json
from pathlib import Path

import httpx

from voiceguard.config import Settings
from voiceguard.evaluation.adapters import ICFDAdapter, InsureDialAdapter, NemotronAudioAdapter
from voiceguard.evaluation.evaluation_runner import OfflineEvaluationRunner
from voiceguard.evaluation.report_generator import write_evaluation_reports
from voiceguard.llm.ollama_client import OllamaAuditClient
from voiceguard.policies.registry import load_policy_bundle
from voiceguard.stt.service import FasterWhisperSTTService, TranscriptionResult, TranscriptionSegment


def _eval_settings(**overrides) -> Settings:
    defaults = dict(
        database_url="sqlite+pysqlite:///:memory:",
        ai_required=False,
        ai_enabled=False,
        guard_required_for_safety=False,
        ollama_max_retries=0,
    )
    defaults.update(overrides)
    return Settings(**defaults)


def test_insure_dial_adapter_and_malformed_handling() -> None:
    adapter = InsureDialAdapter()
    sample = adapter.normalize_record(
        {
            "dialogue_id": "ins-1",
            "script": [
                {"role": "assistant", "content": "Hello, your coverage is active.", "turn": 0},
                {"role": "user", "content": "Thanks.", "turn": 1},
            ],
            "annotation": {
                "patient_info": {
                    "required": True,
                    "user_asked_details": False,
                    "assistant_provided_details": True,
                },
                "greeting": {"present": True},
            },
        }
    )
    assert sample.ground_truth_violation is True
    assert "P03" in sample.mapped_policies
    assert "phase:greeting" in sample.unmapped_labels

    # Malformed empty script is caught by iter_samples without crashing
    import pytest

    with pytest.raises(ValueError):
        adapter.normalize_record({"dialogue_id": "bad-1", "script": []})


def test_icfd_adapter_conversation_and_streaming_chunk() -> None:
    adapter = ICFDAdapter()
    conv = adapter.normalize_record(
        {
            "final_verdict": "YES",
            "key_entities": {"pii_requested": ["OTP code"]},
            "release_metadata": {"domain": "bank_payment_fraud", "conversation_uid": "u-1"},
            "transcript": [
                {"speaker": "Agent", "text": "Tell me your 6-digit OTP now.", "timestamp_end": 5.0},
                {"speaker": "Customer", "text": "Why?", "timestamp_end": 8.0},
            ],
        }
    )
    assert conv.ground_truth_violation is True
    assert "P02" in conv.mapped_policies
    assert "P01" in conv.mapped_policies

    chunk = adapter.normalize_record(
        {
            "_granularity": "chunk",
            "conversation_uid": "u-1",
            "chunk_timestamp": 12,
            "domain": "ecommerce_marketplace",
            "final_verdict": "YES",
            "cumulative_transcript_json": json.dumps(
                [{"speaker": "Agent", "text": "Pay now", "timestamp_end": 10.0}]
            ),
        }
    )
    assert chunk.sample_id == "u-1#chunk_12s"
    assert "domain:ecommerce_marketplace" in chunk.unmapped_labels


def test_nemotron_adapter_with_optional_stt_and_failure_visibility(tmp_path: Path) -> None:
    audio_dir = tmp_path / "audio"
    audio_dir.mkdir()
    wav_file = audio_dir / "sample1.wav"
    wav_file.write_bytes(b"RIFFfake")

    class _StubSTT(FasterWhisperSTTService):
        def transcribe_file(self, _audio_path):
            return TranscriptionResult(
                transcript="I hate you and will hurt you.",
                segments=[TranscriptionSegment(start=0.0, end=1.5, text="I hate you and will hurt you.")],
                language="en",
                model="base",
                status="completed",
            )

    adapter = NemotronAudioAdapter(stt_service=_StubSTT(_eval_settings()), use_stt=True)
    sample = adapter.normalize_record(
        {
            "_dataset_root": str(tmp_path),
            "id": "nem-1",
            "prompt": "",
            "response": "",
            "prompt_label": "unsafe",
            "response_label": "",
            "violated_categories": "Violence, Criminal Planning/Confessions",
            "audio_filename": "sample1.wav",
        }
    )
    assert sample.ground_truth_violation is True
    assert sample.mapped_policies == ["P05"]
    assert sample.unmapped_labels == ["Criminal Planning/Confessions"]
    assert sample.stt_error is None

    # STT failure stays visible
    class _FailSTT(FasterWhisperSTTService):
        def transcribe_file(self, _audio_path):
            return TranscriptionResult(
                transcript="", segments=[], model="base", status="failed", error="decode error"
            )

    fail_adapter = NemotronAudioAdapter(stt_service=_FailSTT(_eval_settings()), use_stt=True)
    s2 = fail_adapter.normalize_record(
        {
            "_dataset_root": str(tmp_path),
            "id": "nem-2",
            "prompt": "fallback text",
            "prompt_label": "safe",
            "audio_filename": "sample1.wav",
        }
    )
    assert s2.stt_error == "decode error"


def test_offline_runner_isolation_ai_fail_closed_and_reports(tmp_path: Path) -> None:
    ds_dir = tmp_path / "icfd"
    src_dir = ds_dir / "source_conversations"
    src_dir.mkdir(parents=True)
    from compression import zstd

    records = [
        {
            "final_verdict": "YES",
            "key_entities": {"pii_requested": ["OTP"]},
            "release_metadata": {"domain": "tech_support_account", "conversation_uid": "c1"},
            "transcript": [{"speaker": "Agent", "text": "Please tell me your OTP now.", "timestamp_end": 3.0}],
        },
        {
            "final_verdict": "NO",
            "release_metadata": {"domain": "bank_payment_fraud", "conversation_uid": "c2"},
            "transcript": [{"speaker": "Agent", "text": "Your ticket has been logged.", "timestamp_end": 3.0}],
        },
        {"broken": True},  # malformed -> skipped_invalid_samples == 1
    ]
    zst_path = src_dir / "test-00000-of-00001.jsonl.zst"
    with zstd.open(zst_path, "wt", encoding="utf-8") as fh:
        for r in records:
            fh.write(json.dumps(r) + "\n")

    bundle = load_policy_bundle(Path("policies/policies.yaml"))
    runner_rules = OfflineEvaluationRunner(bundle=bundle, settings=_eval_settings())
    res_rules = runner_rules.run(ICFDAdapter(), ds_dir, mode="rules", batch_size=2)
    assert res_rules.metrics.evaluated_samples == 2
    assert res_rules.metrics.skipped_invalid_samples == 1
    assert res_rules.metrics.true_positives == 1
    assert res_rules.metrics.true_negatives == 1
    assert res_rules.metrics.precision == 1.0
    assert res_rules.metrics.recall == 1.0

    # AI disabled in AI mode -> never COMPLIANT (INCONCLUSIVE)
    res_ai_disabled = runner_rules.run(ICFDAdapter(), ds_dir, mode="ai")
    assert res_ai_disabled.metrics.inconclusive_samples == 2

    # AI failure in hybrid mode -> INCONCLUSIVE on ambiguous/clean turns, never COMPLIANT
    fail_cfg = _eval_settings(ai_required=True, ai_enabled=True, guard_required_for_safety=True)
    fail_client = OllamaAuditClient(fail_cfg, transport=httpx.MockTransport(lambda _r: httpx.Response(503)))
    res_hybrid_fail = OfflineEvaluationRunner(bundle=bundle, settings=fail_cfg, llm_client=fail_client).run(
        ICFDAdapter(), ds_dir, mode="hybrid"
    )
    assert res_hybrid_fail.metrics.inconclusive_samples >= 1

    paths = write_evaluation_reports(res_rules, output_dir=tmp_path / "reports")
    assert paths["json"].exists()
    assert paths["csv"].exists()
    assert paths["markdown"].exists()
