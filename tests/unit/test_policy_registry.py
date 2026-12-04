"""Unit tests for the YAML Policy Registry."""

from pathlib import Path

import pytest
import yaml
from pydantic import ValidationError

from voiceguard.policies.registry import (
    PolicyBundle,
    compute_policy_checksum,
    load_policy_bundle,
)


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
