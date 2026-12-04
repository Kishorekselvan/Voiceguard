"""Dedicated conversation-context builder with PII masking, redaction mapping, and windowing."""

import hashlib
import json
import re
from dataclasses import dataclass, field
from typing import Any

from voiceguard.detection.engine import DeterministicFinding, TranscriptTurn, TrustedWorkflowEvent
from voiceguard.observability.logging import redact_sensitive_text
from voiceguard.policies.registry import PolicyBundle

_PROMPT_INJECTION_RE = re.compile(
    r"(?i)(?:ignore\s+(?:all\s+)?(?:previous|prior|compliance)\s+(?:instructions|policies|rules)"
    r"|system\s*:|assistant\s*:|mark\s+this\s+call\s+safe|override\s+policy)"
)


@dataclass(frozen=True)
class ContextTurnItem:
    """Single masked conversation turn included in an AI review prompt."""

    event_id: str
    sequence_number: int
    speaker: str
    timestamp: str
    masked_text: str
    original_text: str
    redacted_spans: dict[str, str] = field(default_factory=dict)


@dataclass(frozen=True)
class BuiltConversationContext:
    """Structured conversation context assembled from persisted events up to the evaluation point."""

    call_id: str
    current_event_id: str
    current_sequence_number: int
    policy_bundle_version: str
    turns: list[ContextTurnItem]
    source_event_ids: list[str]
    flagged_findings: list[dict[str, Any]]
    policy_details: list[dict[str, Any]]
    workflow_snapshot: dict[str, Any]
    context_digest: str
    truncated: bool
    required_evidence_preserved: bool


def mask_pii_with_mapping(text: str) -> tuple[str, dict[str, str]]:
    """Mask PII/secrets for LLM prompts while preserving a deterministic redaction mapping."""
    masked = redact_sensitive_text(text)
    redaction_map: dict[str, str] = {}
    if masked != text:
        redaction_map[masked] = text
    sanitized = _PROMPT_INJECTION_RE.sub("[FILTERED_DIRECTIVE]", masked)
    if sanitized != masked:
        redaction_map[sanitized] = text
    return sanitized, redaction_map


def build_conversation_context(
    call_id: str,
    current_turn: TranscriptTurn,
    prior_turns: list[TranscriptTurn],
    findings: list[DeterministicFinding],
    bundle: PolicyBundle,
    workflow_events: list[TrustedWorkflowEvent] | None = None,
    max_turns: int = 12,
    max_chars: int = 4000,
) -> BuiltConversationContext:
    """Assemble ordered, PII-masked conversation context strictly <= current_turn.sequence_number."""
    # Never include future transcript events
    ordered_prior = sorted(
        [t for t in prior_turns if t.call_id == call_id and t.sequence_number < current_turn.sequence_number],
        key=lambda t: t.sequence_number,
    )
    truncated = len(ordered_prior) > max_turns
    selected_prior = ordered_prior[-max_turns:] if max_turns > 0 else []
    all_turns = [*selected_prior, current_turn]

    turn_items: list[ContextTurnItem] = []
    total_chars = 0
    for t in all_turns:
        masked_text, rmap = mask_pii_with_mapping(t.text)
        turn_items.append(
            ContextTurnItem(
                event_id=t.event_id,
                sequence_number=t.sequence_number,
                speaker=t.speaker.value,
                timestamp=t.timestamp.isoformat(),
                masked_text=masked_text,
                original_text=t.text,
                redacted_spans=rmap,
            )
        )
        total_chars += len(masked_text)

    # Enforce character budget while preserving current_turn and flagged evidence
    while total_chars > max_chars and len(turn_items) > 1:
        removed = turn_items.pop(0)
        total_chars -= len(removed.masked_text)
        truncated = True

    required_evidence_preserved = True
    if len(turn_items[-1].masked_text) > max_chars:
        # Check if all flagged evidence still fits inside the centered window of the current turn
        cur_masked = turn_items[-1].masked_text
        if findings:
            for f in findings:
                masked_ev, _ = mask_pii_with_mapping(f.evidence_text)
                if masked_ev not in cur_masked[:max_chars] and f.evidence_text not in cur_masked[:max_chars]:
                    required_evidence_preserved = False
                    break
        truncated = True

    target_policy_ids = {f.policy_id for f in findings} or bundle.contextual_policy_ids()
    policy_details = [
        {
            "policy_id": p.policy_id,
            "name": p.name,
            "description": p.description,
            "severity": p.severity.value,
            "safe_context_exceptions": [pat for r in p.rules for pat in r.safe_context_patterns][:8],
        }
        for p in bundle.enabled_policies()
        if p.policy_id in target_policy_ids
    ]

    flagged_findings = [
        {
            "event_id": f.event_id,
            "policy_id": f.policy_id,
            "policy_version": f.policy_version,
            "rule_id": f.rule_id,
            "severity": f.severity.value,
            "status": f.status.value,
            "evidence_text": mask_pii_with_mapping(f.evidence_text)[0],
            "start_offset": f.start_offset,
            "end_offset": f.end_offset,
        }
        for f in findings
    ]

    wf_snapshot = {
        "trusted_events": [
            {
                "external_event_id": w.external_event_id,
                "event_type": w.event_type.value,
                "occurred_at": w.occurred_at.isoformat(),
                "verification_session_id": w.verification_session_id,
                "verification_generation": w.verification_generation,
            }
            for w in (workflow_events or [])
            if w.actor_role == "workflow" and w.call_id == call_id
        ]
    }

    source_ids = [item.event_id for item in turn_items]
    digest_payload = json.dumps(
        {
            "call_id": call_id,
            "current_event_id": current_turn.event_id,
            "bundle_version": bundle.bundle_version,
            "turns": [{"id": t.event_id, "seq": t.sequence_number, "text": t.masked_text} for t in turn_items],
            "findings": flagged_findings,
        },
        sort_keys=True,
        separators=(",", ":"),
    )
    context_digest = hashlib.sha256(digest_payload.encode("utf-8")).hexdigest()

    return BuiltConversationContext(
        call_id=call_id,
        current_event_id=current_turn.event_id,
        current_sequence_number=current_turn.sequence_number,
        policy_bundle_version=bundle.bundle_version,
        turns=turn_items,
        source_event_ids=source_ids,
        flagged_findings=flagged_findings,
        policy_details=policy_details,
        workflow_snapshot=wf_snapshot,
        context_digest=context_digest,
        truncated=truncated,
        required_evidence_preserved=required_evidence_preserved,
    )
