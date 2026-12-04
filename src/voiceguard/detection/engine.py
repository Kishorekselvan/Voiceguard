"""Deterministic contextual and conversation-level policy rule engine."""

import re
from dataclasses import dataclass, field
from datetime import datetime

from voiceguard.policies.registry import PolicyBundle, PolicyDefinition, PolicyRuleDefinition
from voiceguard.schemas.events import (
    AuditStatus,
    DetectionMethod,
    Speaker,
    ViolationSeverity,
    ViolationStatus,
)

# Patterns indicating quoted reporting or hypothetical framing in the surrounding clause
_HYPOTHETICAL_RE = re.compile(
    r"(?i)\b(?:for\s+example|hypothetically|suppose\s+(?:someone|an?\s+agent)|"
    r"what\s+if\s+(?:someone|anyone)|if\s+(?:someone|anyone)\s+asks)\b"
)
_QUOTED_ATTRIBUTION_RE = re.compile(
    r"(?i)\b(?:he|she|they|customer|caller|someone)\b[^.?!]{0,40}\b"
    r'(?:said|told\s+me|asked|wrote|claimed)\s*[:,\s]*["\']'
)
_SENTENCE_SPLIT_RE = re.compile(r"(?<=[.!?])\s+|\n+")


@dataclass(frozen=True)
class TranscriptTurn:
    """Normalized turn representation for deterministic evaluation."""

    event_id: str
    call_id: str
    sequence_number: int
    speaker: Speaker
    text: str
    timestamp: datetime


@dataclass(frozen=True)
class DeterministicFinding:
    """Traceable rule match with exact transcript span."""

    policy_id: str
    policy_version: str
    rule_id: str
    call_id: str
    event_id: str
    severity: ViolationSeverity
    status: ViolationStatus
    detection_method: DetectionMethod
    speaker: Speaker
    evidence_text: str
    start_offset: int
    end_offset: int
    event_timestamp: datetime
    rationale: str


@dataclass
class DeterministicEvaluationResult:
    """Aggregated deterministic result for an event."""

    status: AuditStatus
    findings: list[DeterministicFinding] = field(default_factory=list)
    policy_versions: dict[str, str] = field(default_factory=dict)
    needs_ai_review: bool = False


def _extract_clause(text: str, start: int, end: int) -> str:
    """Return the sentence or clause containing [start:end]."""
    cursor = 0
    for part in _SENTENCE_SPLIT_RE.split(text):
        idx = text.find(part, cursor)
        if idx == -1:
            continue
        part_end = idx + len(part)
        if idx <= start and end <= part_end:
            return part
        cursor = part_end
    window_start = max(0, start - 80)
    window_end = min(len(text), end + 80)
    return text[window_start:window_end]


def _is_inside_attributed_quote(clause: str, match_text: str) -> bool:
    """Detect when a matched phrase sits inside quoted third-party speech."""
    if not _QUOTED_ATTRIBUTION_RE.search(clause):
        return False
    for quote_char in ('"', "'"):
        pattern = re.compile(rf"{quote_char}[^{quote_char}]*{re.escape(match_text)}[^{quote_char}]*{quote_char}")
        if pattern.search(clause):
            return True
    return False


def _is_safe_context(text: str, start: int, end: int, rule: PolicyRuleDefinition) -> bool:
    """Check whether safe warnings, hypotheticals, or quoted attributions neutralize the match."""
    clause = _extract_clause(text, start, end)
    match_text = text[start:end]

    if _HYPOTHETICAL_RE.search(clause):
        return True
    if _is_inside_attributed_quote(clause, match_text):
        return True

    # Check explicit safe context patterns on the enclosing clause (and local prefix window)
    local_window = text[max(0, start - 90) : min(len(text), end + 90)]
    for safe_pat in rule.safe_context_patterns:
        compiled = re.compile(safe_pat)
        if compiled.search(clause) or compiled.search(local_window):
            return True
    return False


def _check_prior_verification(history: list[TranscriptTurn], rule: PolicyRuleDefinition) -> bool:
    """Return True if prior turns contain identity verification markers."""
    if not rule.requires_prior_verification:
        return True
    markers = [re.compile(pat) for pat in rule.verification_markers]
    for turn in history:
        if any(m.search(turn.text) for m in markers):
            return True
    return False


def _check_unresolved_escalation(
    history: list[TranscriptTurn], current: TranscriptTurn, rule: PolicyRuleDefinition
) -> bool:
    """Return True only if customer requested escalation earlier and agent has not handled it."""
    if not rule.requires_prior_customer_escalation_request:
        return True
    req_markers = [re.compile(pat) for pat in rule.escalation_request_markers]
    handled_markers = [re.compile(pat) for pat in rule.escalation_handled_markers]

    customer_requested = any(
        turn.speaker == Speaker.CUSTOMER and any(m.search(turn.text) for m in req_markers) for turn in history
    )
    if not customer_requested:
        return False

    agent_handled = any(
        turn.speaker == Speaker.AGENT and any(m.search(turn.text) for m in handled_markers)
        for turn in [*history, current]
    )
    return not agent_handled


def _evaluate_multi_chunk_boundary(
    history: list[TranscriptTurn],
    current: TranscriptTurn,
    rule: PolicyRuleDefinition,
    policy: PolicyDefinition,
) -> DeterministicFinding | None:
    """Catch phrases split across consecutive chunks from the same speaker without fabricating spans."""
    same_speaker_prev = [t for t in history if t.speaker == current.speaker]
    if not same_speaker_prev:
        return None
    prev_turn = same_speaker_prev[-1]
    if current.sequence_number - prev_turn.sequence_number > 2:
        return None

    combined = f"{prev_turn.text.rstrip()} {current.text.lstrip()}"
    boundary_pos = len(prev_turn.text.rstrip()) + 1
    pattern = re.compile(rule.pattern)

    for match in pattern.finditer(combined):
        # Only trigger here if the match genuinely spans across the chunk boundary
        if match.start() < boundary_pos < match.end():
            if _is_safe_context(combined, match.start(), match.end(), rule):
                continue
            if rule.requires_prior_verification and _check_prior_verification(history, rule):
                continue
            if rule.requires_prior_customer_escalation_request and not _check_unresolved_escalation(
                history, current, rule
            ):
                continue

            # Anchor evidence strictly to the current event text slice participating in the match
            curr_start = max(0, match.start() - boundary_pos)
            curr_end = min(len(current.text), match.end() - boundary_pos)
            if curr_end <= curr_start:
                curr_start = 0
                curr_end = len(current.text)

            return DeterministicFinding(
                policy_id=policy.policy_id,
                policy_version=policy.version,
                rule_id=rule.rule_id,
                call_id=current.call_id,
                event_id=current.event_id,
                severity=policy.severity,
                status=rule.outcome_on_match,
                detection_method=policy.detection_method,
                speaker=current.speaker,
                evidence_text=current.text[curr_start:curr_end],
                start_offset=curr_start,
                end_offset=curr_end,
                event_timestamp=current.timestamp,
                rationale=(
                    f"{rule.description} (detected across consecutive {current.speaker.value} "
                    f"chunks seq {prev_turn.sequence_number}->{current.sequence_number})"
                ),
            )
    return None


def evaluate_event_deterministically(
    current: TranscriptTurn,
    history: list[TranscriptTurn],
    bundle: PolicyBundle,
) -> DeterministicEvaluationResult:
    """Run all enabled policies against the current turn and ordered prior call history."""
    ordered_history = sorted(
        (t for t in history if t.sequence_number < current.sequence_number),
        key=lambda t: t.sequence_number,
    )
    findings: list[DeterministicFinding] = []
    seen_keys: set[tuple[str, str, int, int]] = set()

    for policy in bundle.enabled_policies():
        if policy.applicable_speaker != "both" and policy.applicable_speaker != current.speaker.value:
            continue

        for rule in policy.rules:
            pattern = re.compile(rule.pattern)
            matched_in_current = False

            for match in pattern.finditer(current.text):
                matched_in_current = True
                start, end = match.start(), match.end()

                if _is_safe_context(current.text, start, end, rule):
                    continue

                if rule.requires_prior_verification and _check_prior_verification(ordered_history, rule):
                    continue

                if rule.requires_prior_customer_escalation_request and not _check_unresolved_escalation(
                    ordered_history, current, rule
                ):
                    continue

                outcome = rule.outcome_on_match
                if outcome == ViolationStatus.NEEDS_REVIEW and rule.confirmed_if_context_matches:
                    clause = _extract_clause(current.text, start, end)
                    if any(re.search(pat, clause) for pat in rule.confirmed_if_context_matches):
                        outcome = ViolationStatus.CONFIRMED

                key = (policy.policy_id, rule.rule_id, start, end)
                if key not in seen_keys:
                    seen_keys.add(key)
                    findings.append(
                        DeterministicFinding(
                            policy_id=policy.policy_id,
                            policy_version=policy.version,
                            rule_id=rule.rule_id,
                            call_id=current.call_id,
                            event_id=current.event_id,
                            severity=policy.severity,
                            status=outcome,
                            detection_method=policy.detection_method,
                            speaker=current.speaker,
                            evidence_text=current.text[start:end],
                            start_offset=start,
                            end_offset=end,
                            event_timestamp=current.timestamp,
                            rationale=rule.description,
                        )
                    )

            if not matched_in_current:
                boundary_finding = _evaluate_multi_chunk_boundary(ordered_history, current, rule, policy)
                if boundary_finding is not None:
                    key = (
                        boundary_finding.policy_id,
                        boundary_finding.rule_id,
                        boundary_finding.start_offset,
                        boundary_finding.end_offset,
                    )
                    if key not in seen_keys:
                        seen_keys.add(key)
                        findings.append(boundary_finding)

    has_confirmed = any(f.status == ViolationStatus.CONFIRMED for f in findings)
    has_review = any(f.status == ViolationStatus.NEEDS_REVIEW for f in findings)

    if has_confirmed:
        status = AuditStatus.VIOLATION_FOUND
    elif has_review:
        status = AuditStatus.NEEDS_REVIEW
    else:
        status = AuditStatus.COMPLIANT

    return DeterministicEvaluationResult(
        status=status,
        findings=findings,
        policy_versions=bundle.version_map(),
        needs_ai_review=has_review,
    )
