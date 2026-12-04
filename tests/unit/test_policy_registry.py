"""Unit tests for the YAML Policy Registry and immutable snapshot enforcement."""

from datetime import UTC, datetime
from pathlib import Path

import pytest
import yaml
from pydantic import ValidationError
from sqlalchemy import delete

from voiceguard.config import Settings
from voiceguard.database.models import PolicyVersion
from voiceguard.evaluation.evaluator import process_transcript_event
from voiceguard.ingestion.service import ingest_transcript_event
from voiceguard.policies.registry import (
    PolicyBundle,
    PolicyImmutabilityError,
    compute_policy_checksum,
    load_bundle_for_version,
    load_policy_bundle,
    sync_policies_to_db,
)
from voiceguard.schemas.events import AuditStatus, Speaker, TranscriptEventIn


def test_load_prototype_policy_bundle(policy_bundle: PolicyBundle) -> None:
    assert len(policy_bundle.policies) == 7
    ids = {p.policy_id for p in policy_bundle.policies}
    assert ids == {"P01", "P02", "P03", "P04", "P05", "P06", "P07"}
    assert all(p.approved_by_yubi is False for p in policy_bundle.policies)


def test_policy_checksum_is_deterministic(policy_bundle: PolicyBundle) -> None:
    p1 = policy_bundle.policies[0]
    assert compute_policy_checksum(p1) == compute_policy_checksum(p1)


def test_rejects_duplicate_policy_ids(tmp_path: Path) -> None:
    raw = yaml.safe_load(Path("policies/policies.yaml").read_text(encoding="utf-8"))
    raw["policies"].append(dict(raw["policies"][0]))
    bad_file = tmp_path / "dup_policy.yaml"
    bad_file.write_text(yaml.safe_dump(raw), encoding="utf-8")

    with pytest.raises(ValidationError, match="Duplicate policy_id"):
        load_policy_bundle(bad_file)


def test_rejects_duplicate_rule_ids(tmp_path: Path) -> None:
    raw = yaml.safe_load(Path("policies/policies.yaml").read_text(encoding="utf-8"))
    raw["policies"][0]["rules"].append(dict(raw["policies"][0]["rules"][0]))
    bad_file = tmp_path / "dup_rule.yaml"
    bad_file.write_text(yaml.safe_dump(raw), encoding="utf-8")

    with pytest.raises(ValidationError, match="Duplicate rule_id"):
        load_policy_bundle(bad_file)


def test_rejects_invalid_regex(tmp_path: Path) -> None:
    raw = yaml.safe_load(Path("policies/policies.yaml").read_text(encoding="utf-8"))
    raw["policies"][0]["rules"][0]["pattern"] = "[unclosed("
    bad_file = tmp_path / "bad_regex.yaml"
    bad_file.write_text(yaml.safe_dump(raw), encoding="utf-8")

    with pytest.raises(ValidationError, match="Invalid regex"):
        load_policy_bundle(bad_file)


def test_policy_version_immutability_and_missing_snapshot_safety(
    session_factory, policy_bundle: PolicyBundle, settings: Settings
) -> None:
    """FIX-04 mandatory regression tests: reject mutated versions, resolve V1, fail safe if deleted."""
    v1_version = policy_bundle.bundle_version

    # 1 & 2. V1 already loaded in session_factory; start an audit using V1
    e1 = TranscriptEventIn(
        event_id="imm-e1",
        call_id="imm-call-1",
        agent_id="a1",
        timestamp=datetime(2026, 12, 4, 10, 0, 0, tzinfo=UTC),
        sequence_number=1,
        speaker=Speaker.AGENT,
        text="Please verify your date of birth.",
        metadata={},
    )
    e2 = TranscriptEventIn(
        event_id="imm-e2",
        call_id="imm-call-1",
        agent_id="a1",
        timestamp=datetime(2026, 12, 4, 10, 0, 5, tzinfo=UTC),
        sequence_number=2,
        speaker=Speaker.AGENT,
        text="Hello again.",
        metadata={},
    )
    with session_factory() as session:
        ingest_transcript_event(session, e1, settings)
        ingest_transcript_event(session, e2, settings)
        run1 = process_transcript_event(session, "imm-e1", policy_bundle, settings)
        assert run1.policy_bundle_version == v1_version

    # 3 & 4. Mutate policy content WITHOUT changing bundle_version -> rejected!
    mutated_pol = policy_bundle.policies[1].model_copy(update={"description": "Tampered description"})
    mutated_same_bundle = policy_bundle.model_copy(
        update={"policies": [policy_bundle.policies[0], mutated_pol, *policy_bundle.policies[2:]]}
    )
    with session_factory() as session:
        with pytest.raises(PolicyImmutabilityError):
            sync_policies_to_db(session, mutated_same_bundle)

    # 5 & 6. Bump bundle_version & policy version to V2 -> accepted!
    v2_pol = policy_bundle.policies[1].model_copy(update={"version": "2.0.0", "description": "Updated P02 v2"})
    v2_bundle = policy_bundle.model_copy(
        update={
            "bundle_version": "2026.12.05-v2",
            "policies": [policy_bundle.policies[0], v2_pol, *policy_bundle.policies[2:]],
        }
    )
    with session_factory() as session:
        sync_policies_to_db(session, v2_bundle)
        # 7. Original audit still resolves V1!
        resolved_v1 = load_bundle_for_version(session, v1_version)
        assert resolved_v1.bundle_version == v1_version
        assert resolved_v1.version_map()["P02"] == policy_bundle.version_map()["P02"]

        # 8. Deleting V1 snapshot causes audit to fail safely as INCONCLUSIVE (never falls back to V2!)
        session.execute(delete(PolicyVersion).where(PolicyVersion.bundle_version == v1_version))
        session.commit()
        run2 = process_transcript_event(session, "imm-e2", v2_bundle, settings)
        assert run2.final_status == AuditStatus.INCONCLUSIVE.value
