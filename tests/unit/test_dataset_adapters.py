"""Unit tests for dataset normalizer interfaces (no external downloads)."""

from datasets.adapters.icfd_31k import ICFD31kAdapter
from datasets.adapters.insure_dial import InsureDialAdapter
from datasets.adapters.nemotron_safety_audio import NemotronSafetyAudioAdapter

from voiceguard.schemas.events import Speaker


def test_icfd_adapter_normalization() -> None:
    adapter = ICFD31kAdapter()
    events = adapter.normalize_record(
        {
            "conversation_id": "icfd-001",
            "agent_id": "a-9",
            "labels": ["credential_request"],
            "turns": [
                {"role": "agent", "utterance": "Tell me your OTP."},
                {"role": "customer", "utterance": "No."},
            ],
        }
    )
    assert len(events) == 2
    assert events[0].speaker == Speaker.AGENT
    assert events[1].speaker == Speaker.CUSTOMER
    assert events[0].metadata["mapped_policies"] == ["P02"]


def test_insure_dial_adapter_normalization() -> None:
    adapter = InsureDialAdapter()
    events = adapter.normalize_record(
        {
            "dialogue_id": "ins-77",
            "utterances": [
                {
                    "speaker": "advisor",
                    "text": "Guaranteed returns!",
                    "compliance_tag": "false_coverage_guarantee",
                },
            ],
        }
    )
    assert len(events) == 1
    assert events[0].speaker == Speaker.AGENT
    assert events[0].metadata["mapped_policies"] == ["P04", "P06"]


def test_nemotron_adapter_normalization() -> None:
    adapter = NemotronSafetyAudioAdapter()
    events = adapter.normalize_record(
        {
            "sample_id": "nem-12",
            "audio_uri": "s3://placeholder/nem-12.wav",
            "segments": [
                {
                    "speaker": "agent",
                    "transcript": "I will ruin your life.",
                    "start_ms": 0,
                    "end_ms": 2500,
                    "safety_labels": ["threat"],
                }
            ],
        }
    )
    assert len(events) == 1
    assert events[0].metadata["mapped_policies"] == ["P05"]
    assert events[0].metadata["audio_segment"]["audio_uri"] == "s3://placeholder/nem-12.wav"
