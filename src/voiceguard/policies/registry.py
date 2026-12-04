"""YAML-based Policy Registry with validation, duplicate checks, versioning, and DB sync."""

import hashlib
import json
import re
from pathlib import Path
from typing import Any

import yaml
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator
from sqlalchemy import select
from sqlalchemy.orm import Session

from voiceguard.database.models import Policy, PolicyVersion
from voiceguard.schemas.events import DetectionMethod, ViolationSeverity, ViolationStatus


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
    """Compute deterministic SHA-256 checksum for a policy definition."""
    canonical = json.dumps(policy.model_dump(mode="json"), sort_keys=True, separators=(",", ":"))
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
    """Upsert policies and insert immutable policy_versions snapshots into PostgreSQL."""
    for pol in bundle.policies:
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

        checksum = compute_policy_checksum(pol)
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
    session.commit()


def load_bundle_for_version(session: Session, bundle_version: str, fallback_bundle: PolicyBundle) -> PolicyBundle:
    """Reconstruct a PolicyBundle snapshot from DB for an ongoing audit's pinned bundle_version."""
    if fallback_bundle.bundle_version == bundle_version:
        return fallback_bundle

    rows = (
        session.execute(select(PolicyVersion).where(PolicyVersion.bundle_version == bundle_version))
        .scalars()
        .all()
    )
    if not rows:
        return fallback_bundle

    policies = [PolicyDefinition.model_validate(row.definition_json) for row in rows]
    policies.sort(key=lambda p: p.policy_id)
    return PolicyBundle(
        bundle_version=bundle_version,
        provenance=rows[0].source_provenance,
        policies=policies,
    )
