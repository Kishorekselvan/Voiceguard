"""YAML-based Policy Registry with validation, duplicate checks, immutable versioning, and DB sync."""

import hashlib
import json
import re
from pathlib import Path
from typing import Any

import yaml
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator
from sqlalchemy import select
from sqlalchemy.orm import Session

from voiceguard.database.models import Policy, PolicyBundleRecord, PolicyVersion
from voiceguard.schemas.events import DetectionMethod, ViolationSeverity, ViolationStatus


class PolicyImmutabilityError(Exception):
    """Raised when attempting to alter policy content under an already-persisted version."""


class MissingPolicySnapshotError(Exception):
    """Raised when an audit requests a historical policy snapshot missing from storage."""


class PolicyRuleDefinition(BaseModel):
    """Single rule inside a policy."""

    model_config = ConfigDict(extra="allow")

    rule_id: str = Field(..., min_length=1, max_length=64)
    description: str = Field(..., min_length=1)
    pattern: str = Field(..., min_length=1)
    outcome_on_match: ViolationStatus = ViolationStatus.CONFIRMED
    safe_context_patterns: list[str] = Field(default_factory=list)
    confirmed_if_context_matches: list[str] = Field(default_factory=list)
    requires_prior_verification: bool = False
    verification_markers: list[str] = Field(default_factory=list)
    requires_prior_customer_escalation_request: bool = False
    escalation_request_markers: list[str] = Field(default_factory=list)
    escalation_handled_markers: list[str] = Field(default_factory=list)
    require_luhn: bool = False
    min_digits: int | None = None
    max_digits: int | None = None
    require_any_context_patterns: list[str] = Field(default_factory=list)
    non_card_identifier_patterns: list[str] = Field(default_factory=list)

    @field_validator("pattern")
    @classmethod
    def validate_regex(cls, value: str) -> str:
        try:
            re.compile(value)
        except re.error as exc:
            raise ValueError(f"Invalid regex pattern '{value}': {exc}") from exc
        return value

    @field_validator(
        "safe_context_patterns",
        "confirmed_if_context_matches",
        "verification_markers",
        "escalation_request_markers",
        "escalation_handled_markers",
        "require_any_context_patterns",
        "non_card_identifier_patterns",
    )
    @classmethod
    def validate_regex_list(cls, patterns: list[str]) -> list[str]:
        for pat in patterns:
            try:
                re.compile(pat)
            except re.error as exc:
                raise ValueError(f"Invalid regex pattern '{pat}': {exc}") from exc
        return patterns


class PolicyDefinition(BaseModel):
    """Validated policy entry."""

    model_config = ConfigDict(extra="forbid")

    policy_id: str = Field(..., pattern=r"^P\d{2,}$")
    name: str = Field(..., min_length=1, max_length=128)
    description: str = Field(..., min_length=1)
    severity: ViolationSeverity
    applicable_speaker: str = Field(..., pattern=r"^(agent|customer|both)$")
    detection_method: DetectionMethod
    version: str = Field(..., min_length=1, max_length=32)
    source_provenance: str = Field(..., min_length=1)
    enabled: bool = True
    approved_by_yubi: bool = False
    evidence_requirements: dict[str, Any] = Field(default_factory=dict)
    rules: list[PolicyRuleDefinition] = Field(..., min_length=1)

    @model_validator(mode="after")
    def validate_unique_rules(self) -> "PolicyDefinition":
        seen_rules: set[str] = set()
        for rule in self.rules:
            if rule.rule_id in seen_rules:
                raise ValueError(f"Duplicate rule_id '{rule.rule_id}' in policy '{self.policy_id}'")
            seen_rules.add(rule.rule_id)
        return self


class PolicyBundle(BaseModel):
    """Top-level policy catalog loaded from YAML."""

    model_config = ConfigDict(extra="forbid")

    bundle_version: str = Field(..., min_length=1, max_length=64)
    provenance: str = Field(..., min_length=1)
    policies: list[PolicyDefinition] = Field(..., min_length=1)

    @model_validator(mode="after")
    def validate_unique_policy_ids(self) -> "PolicyBundle":
        seen: set[str] = set()
        for policy in self.policies:
            if policy.policy_id in seen:
                raise ValueError(f"Duplicate policy_id detected: '{policy.policy_id}'")
            seen.add(policy.policy_id)
        return self

    def version_map(self) -> dict[str, str]:
        """Return mapping of enabled policy_id -> version for audit snapshots."""
        return {p.policy_id: p.version for p in self.policies if p.enabled}

    def enabled_policies(self) -> list[PolicyDefinition]:
        return [p for p in self.policies if p.enabled]


def compute_policy_checksum(policy: PolicyDefinition) -> str:
    """Compute deterministic SHA-256 checksum for a canonicalized policy definition."""
    canonical = json.dumps(policy.model_dump(mode="json"), sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def compute_bundle_checksum(bundle: PolicyBundle) -> str:
    """Compute deterministic SHA-256 checksum across an entire PolicyBundle."""
    canonical = json.dumps(
        {
            "bundle_version": bundle.bundle_version,
            "provenance": bundle.provenance,
            "policies": [p.model_dump(mode="json") for p in sorted(bundle.policies, key=lambda x: x.policy_id)],
        },
        sort_keys=True,
        separators=(",", ":"),
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def load_policy_bundle(path: str | Path) -> PolicyBundle:
    """Load and validate a YAML policy file."""
    policy_path = Path(path)
    if not policy_path.exists():
        raise FileNotFoundError(f"Policy registry file not found: {policy_path}")
    raw = yaml.safe_load(policy_path.read_text(encoding="utf-8"))
    if not isinstance(raw, dict):
        raise ValueError(f"Invalid YAML structure in {policy_path}: expected mapping")
    return PolicyBundle.model_validate(raw)


def sync_policies_to_db(session: Session, bundle: PolicyBundle) -> None:
    """Synchronize policy registry and whole-bundle provenance/checksum while enforcing immutability."""
    bundle_checksum = compute_bundle_checksum(bundle)
    existing_bundle_rec = session.get(PolicyBundleRecord, bundle.bundle_version)
    if existing_bundle_rec is not None:
        if (
            existing_bundle_rec.bundle_checksum != bundle_checksum
            or existing_bundle_rec.provenance != bundle.provenance
        ):
            raise PolicyImmutabilityError(
                f"Policy bundle version '{bundle.bundle_version}' is immutable and already exists "
                "with different content or provenance."
            )

    existing_bundle_rows = (
        session.execute(select(PolicyVersion).where(PolicyVersion.bundle_version == bundle.bundle_version))
        .scalars()
        .all()
    )
    incoming_checksums = {pol.policy_id: (pol.version, compute_policy_checksum(pol)) for pol in bundle.policies}

    if existing_bundle_rows:
        stored_map = {row.policy_id: (row.version, row.checksum) for row in existing_bundle_rows}
        if stored_map != incoming_checksums:
            raise PolicyImmutabilityError(
                f"Policy bundle version '{bundle.bundle_version}' is immutable and already exists "
                "with different policy content. Increment bundle_version to publish policy changes."
            )

    for pol in bundle.policies:
        checksum = incoming_checksums[pol.policy_id][1]
        same_pol_ver_rows = (
            session.execute(
                select(PolicyVersion).where(
                    PolicyVersion.policy_id == pol.policy_id,
                    PolicyVersion.version == pol.version,
                )
            )
            .scalars()
            .all()
        )
        for row in same_pol_ver_rows:
            if row.checksum != checksum:
                raise PolicyImmutabilityError(
                    f"Policy '{pol.policy_id}' version '{pol.version}' already exists with a different "
                    "checksum. Bump policy version before altering rules."
                )

        existing_policy = session.get(Policy, pol.policy_id)
        if existing_policy is None:
            existing_policy = Policy(
                policy_id=pol.policy_id,
                name=pol.name,
                description=pol.description,
                current_version=pol.version,
                enabled=pol.enabled,
                approved_by_yubi=pol.approved_by_yubi,
            )
            session.add(existing_policy)
            session.flush()
        else:
            existing_policy.name = pol.name
            existing_policy.description = pol.description
            existing_policy.current_version = pol.version
            existing_policy.enabled = pol.enabled
            existing_policy.approved_by_yubi = pol.approved_by_yubi

        stmt = select(PolicyVersion).where(
            PolicyVersion.policy_id == pol.policy_id,
            PolicyVersion.version == pol.version,
            PolicyVersion.bundle_version == bundle.bundle_version,
        )
        existing_ver = session.execute(stmt).scalar_one_or_none()
        if existing_ver is None:
            session.add(
                PolicyVersion(
                    policy_id=pol.policy_id,
                    version=pol.version,
                    bundle_version=bundle.bundle_version,
                    checksum=checksum,
                    definition_json=pol.model_dump(mode="json"),
                    source_provenance=pol.source_provenance,
                    approved_by_yubi=pol.approved_by_yubi,
                )
            )

    if existing_bundle_rec is None:
        session.add(
            PolicyBundleRecord(
                bundle_version=bundle.bundle_version,
                provenance=bundle.provenance,
                bundle_checksum=bundle_checksum,
                policy_count=len(bundle.policies),
            )
        )
    session.commit()


def load_bundle_for_version(session: Session, bundle_version: str) -> PolicyBundle:
    """Reconstruct immutable PolicyBundle from DB and verify bundle-level checksum & provenance."""
    rows = (
        session.execute(select(PolicyVersion).where(PolicyVersion.bundle_version == bundle_version))
        .scalars()
        .all()
    )
    if not rows:
        raise MissingPolicySnapshotError(
            f"Policy snapshot for bundle_version '{bundle_version}' was not found in database."
        )

    policies: list[PolicyDefinition] = []
    for row in rows:
        pol = PolicyDefinition.model_validate(row.definition_json)
        if compute_policy_checksum(pol) != row.checksum:
            raise PolicyImmutabilityError(
                f"Checksum mismatch for stored snapshot '{bundle_version}' policy '{pol.policy_id}'."
            )
        policies.append(pol)

    policies.sort(key=lambda p: p.policy_id)
    bundle_rec = session.get(PolicyBundleRecord, bundle_version)
    if bundle_rec is not None:
        if len(policies) != bundle_rec.policy_count:
            raise PolicyImmutabilityError(
                f"Policy bundle '{bundle_version}' is incomplete: "
                f"expected {bundle_rec.policy_count}, found {len(policies)}."
            )
        reconstructed = PolicyBundle(
            bundle_version=bundle_version,
            provenance=bundle_rec.provenance,
            policies=policies,
        )
        if compute_bundle_checksum(reconstructed) != bundle_rec.bundle_checksum:
            raise PolicyImmutabilityError(
                f"Bundle-level checksum mismatch for stored snapshot '{bundle_version}'."
            )
        return reconstructed

    return PolicyBundle(
        bundle_version=bundle_version,
        provenance=rows[0].source_provenance,
        policies=policies,
    )
