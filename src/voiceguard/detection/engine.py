"""Deterministic contextual, state-machine, and Luhn-validated policy rule engine."""

import re
from dataclasses import dataclass, field
from datetime import datetime
from enum import StrEnum
from typing import Any

from voiceguard.policies.registry import PolicyBundle, PolicyDefinition, PolicyRuleDefinition
from voiceguard.schemas.events import (
    AuditStatus,
    DetectionMethod,
    Speaker,
    ViolationSeverity,
    ViolationStatus,
)


class VerificationState(StrEnum):
    NOT_STARTED = "NOT_STARTED"
    CHALLENGE_ISSUED = "CHALLENGE_ISSUED"
    RESPONSE_RECEIVED = "RESPONSE_RECEIVED"
    VERIFICATION_FAILED = "VERIFICATION_FAILED"
    VERIFICATION_CONFIRMED = "VERIFICATION_CONFIRMED"


class EscalationState(StrEnum):
    NONE = "NONE"
    REQUESTED = "REQUESTED"
    ACKNOWLEDGED = "ACKNOWLEDGED"
    TRANSFERRING = "TRANSFERRING"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"
    REFUSED = "REFUSED"


_HYPOTHETICAL_RE = re.compile(
    r"(?i)\b(?:for\s+example|hypothetically|suppose\s+(?:someone|an?\s+agent)|"
    r"what\s+if\s+(?:someone|anyone)|if\s+(?:someone|anyone)\s+asks)\b"
)
_QUOTED_ATTRIBUTION_RE = re.compile(
    r"(?i)\b(?:he|she|they|customer|caller|someone)\b[^.?!]{0,40}\b"
    r'(?:said|told\s+me|asked|wrote|claimed|stated)\s*[:,\s]*["\']'
)
_QUOTE_EXPLANATION_SAFE_RE = re.compile(
    r"(?i)\b(?:fraud|scam|never|do\s+not|don't|unsafe|prohibit|warn(?:ed|ing)?|explain(?:ed|ing)?|reported)\b"
)
_SENTENCE_SPLIT_RE = re.compile(r"(?<=[.!?])\s+|\n+|;\s*")
_CLAUSE_CONTRAST_RE = re.compile(r",?\s+\b(?:but|however|yet)\b\s+", re.IGNORECASE)

# P03 state machine patterns (strictly distinguishes challenge vs failure vs metadata confirmation)
_CHALLENGE_PATTERNS = (
    re.compile(
        r"(?i)\b(?:please\s+(?:verify|confirm)|can\s+you\s+(?:verify|confirm)|need\s+to\s+verify)\s+"
        r"(?:your\s+)?(?:identity|kyc|date\s+of\s+birth|dob|full\s+name|registered\s+mobile|pan|last\s+four)\b"
    ),
)
_VERIFICATION_FAILURE_PATTERNS = (
    re.compile(
        r"(?i)\b(?:verification\s+(?:failed|unsuccessful)|could\s+not\s+verify\s+your\s+identity|"
        r"unable\s+to\s+verify|date\s+of\s+birth\s+does\s+not\s+match|dob\s+mismatch|details\s+do\s+not\s+match)\b"
    ),
)
_CUSTOMER_RESPONSE_PATTERNS = (
    re.compile(
        r"(?i)\b(?:my\s+(?:date\s+of\s+birth|dob|name|registered\s+mobile|number)\s+is|"
        r"born\s+on|date\s+of\s+birth\s+is)\b"
    ),
)

# P07 escalation state machine patterns
_ESC_ACK_PATTERNS = (
    re.compile(
        r"(?i)\b(?:i\s+understand\s+you(?:'d|\s+would)\s+like\s+(?:a|to\s+speak)|"
        r"acknowledg(?:e|ing)\s+your\s+escalation|let\s+me\s+(?:escalate|get\s+a\s+supervisor|create\s+a\s+grievance))\b"
    ),
)
_ESC_TRANSFER_PATTERNS = (
    re.compile(
        r"(?i)\b(?:transfer(?:ring)?\s+you\s+(?:now\s+)?to|connecting\s+you\s+to\s+(?:a|my)\s+"
        r"(?:supervisor|manager|grievance)|escalating\s+now\s+to)\b"
    ),
)
_ESC_COMPLETED_PATTERNS = (
    re.compile(
        r"(?i)\b(?:connected\s+to\s+(?:a|the)\s+(?:supervisor|manager)|handover\s+completed|"
        r"grievance\s+ticket\s+(?:created|number)|supervisor\s+has\s+joined)\b"
    ),
)
_ESC_FAILED_PATTERNS = (
    re.compile(
        r"(?i)\b(?:transfer\s+failed|unable\s+to\s+(?:transfer|connect)|call\s+dropped\s+during\s+transfer|"
        r"supervisor\s+did\s+not\s+answer)\b"
    ),
)
_ESC_REFUSE_PATTERNS = (
    re.compile(
        r"(?i)\b(?:no\s+supervisor\s+available|i\s+will\s+not\s+transfer\s+you|cannot\s+escalate\s+this|"
        r"refuse\s+to\s+transfer|no\s+manager\s+to\s+speak\s+with)\b"
    ),
)


@dataclass(frozen=True)
class TranscriptTurn:
    """Normalized turn representation for deterministic evaluation."""

    event_id: str
    call_id: str
    sequence_number: int
    speaker: Speaker
    text: str
    timestamp: datetime
    metadata: dict[str, Any] = field(default_factory=dict)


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
    verification_state: VerificationState = VerificationState.NOT_STARTED
    escalation_state: EscalationState = EscalationState.NONE


def luhn_checksum_valid(digits: str) -> bool:
    """Validate payment card number using the Luhn mod-10 algorithm."""
    if not digits.isdigit() or len(digits) < 13 or len(digits) > 19:
        return False
    # Reject trivial repeated digits like 0000000000000000
    if len(set(digits)) == 1:
        return False
    total = 0
    reverse_digits = digits[::-1]
    for idx, ch in enumerate(reverse_digits):
        n = int(ch)
        if idx % 2 == 1:
            n *= 2
            if n > 9:
                n -= 9
        total += n
    return total % 10 == 0


def _iter_span_parts(text: str, splitter: re.Pattern[str], base_offset: int = 0) -> list[tuple[int, int, str]]:
    spans: list[tuple[int, int, str]] = []
    pos = 0
    for match in splitter.finditer(text):
        part = text[pos : match.start()]
        if part:
            spans.append((base_offset + pos, base_offset + match.start(), part))
        pos = match.end()
    if pos < len(text):
        spans.append((base_offset + pos, base_offset + len(text), text[pos:]))
    return spans


def _extract_sentence_and_subclause(text: str, start: int, end: int) -> tuple[str, str]:
    """Return (enclosing_sentence, enclosing_subclause) strictly containing [start:end]."""
    sentences = _iter_span_parts(text, _SENTENCE_SPLIT_RE)
    enclosing_sentence = text
    sentence_start = 0
    for s_start, s_end, s_text in sentences:
        if s_start <= start and end <= s_end:
            enclosing_sentence = s_text
            sentence_start = s_start
            break

    subclauses = _iter_span_parts(enclosing_sentence, _CLAUSE_CONTRAST_RE, base_offset=sentence_start)
    for c_start, c_end, c_text in subclauses:
        if c_start <= start and end <= c_end:
            return enclosing_sentence, c_text
    return enclosing_sentence, enclosing_sentence


def _classify_attributed_quote(sentence: str, match_text: str) -> str:
    """Return NONE, SAFE_EXPLANATION, or AMBIGUOUS_QUOTE for quoted speech."""
    if not _QUOTED_ATTRIBUTION_RE.search(sentence):
        return "NONE"
    for quote_char in ('"', "'"):
        pattern = re.compile(rf"{quote_char}[^{quote_char}]*{re.escape(match_text)}[^{quote_char}]*{quote_char}")
        if pattern.search(sentence):
            if _QUOTE_EXPLANATION_SAFE_RE.search(sentence):
                return "SAFE_EXPLANATION"
            return "AMBIGUOUS_QUOTE"
    return "NONE"


def _evaluate_match_context(text: str, start: int, end: int, rule: PolicyRuleDefinition) -> str:
    """Evaluate localized clause context; returns 'VIOLATION', 'SAFE', or 'AMBIGUOUS_REVIEW'."""
    sentence, subclause = _extract_sentence_and_subclause(text, start, end)
    match_text = text[start:end]

    quote_status = _classify_attributed_quote(sentence, match_text)
    if quote_status == "SAFE_EXPLANATION":
        return "SAFE"
    if quote_status == "AMBIGUOUS_QUOTE":
        return "AMBIGUOUS_REVIEW"

    if _HYPOTHETICAL_RE.search(subclause):
        return "SAFE"

    # Evaluate safe_context_patterns strictly inside the same sub-clause (no cross-sentence windows!)
    for safe_pat in rule.safe_context_patterns:
        if re.search(safe_pat, subclause):
            return "SAFE"

    return "VIOLATION"


def compute_verification_state(history: list[TranscriptTurn], call_id: str) -> VerificationState:
    """Compute P03 identity verification state strictly within call_id scope.

    Trusted workflow metadata overrides transcript inference. Transcript phrasing alone
    never transitions into VERIFICATION_CONFIRMED.
    """
    state = VerificationState.NOT_STARTED
    for turn in sorted(history, key=lambda t: t.sequence_number):
        if turn.call_id != call_id:
            continue

        meta = turn.metadata or {}
        raw_status = str(meta.get("verification_status", meta.get("kyc_status", ""))).strip().upper()
        session_scope = str(meta.get("verification_session_id", call_id))

        if raw_status:
            if session_scope != call_id:
                # Reject attempts to reuse a verification token from another call/session
                continue
            if raw_status in ("VERIFICATION_CONFIRMED", "CONFIRMED", "PASSED", "VERIFIED"):
                state = VerificationState.VERIFICATION_CONFIRMED
                continue
            if raw_status in ("VERIFICATION_FAILED", "FAILED", "REJECTED"):
                state = VerificationState.VERIFICATION_FAILED
                continue
            if raw_status in ("RESPONSE_RECEIVED",):
                state = VerificationState.RESPONSE_RECEIVED
                continue
            if raw_status in ("CHALLENGE_ISSUED", "PENDING"):
                state = VerificationState.CHALLENGE_ISSUED
                continue

        # Transcript-only state transitions (cannot confirm verification!)
        if turn.speaker == Speaker.AGENT:
            if any(p.search(turn.text) for p in _VERIFICATION_FAILURE_PATTERNS):
                state = VerificationState.VERIFICATION_FAILED
            elif state in (VerificationState.NOT_STARTED, VerificationState.VERIFICATION_FAILED) and any(
                p.search(turn.text) for p in _CHALLENGE_PATTERNS
            ):
                state = VerificationState.CHALLENGE_ISSUED
        elif turn.speaker == Speaker.CUSTOMER:
            if state == VerificationState.CHALLENGE_ISSUED and any(
                p.search(turn.text) for p in _CUSTOMER_RESPONSE_PATTERNS
            ):
                state = VerificationState.RESPONSE_RECEIVED

    return state


def compute_escalation_state(
    history: list[TranscriptTurn],
    current: TranscriptTurn,
    request_markers: list[str],
    handled_markers: list[str],
) -> EscalationState:
    """Sequence-aware P07 escalation state machine.

    Each new customer escalation request resets completion status and must be handled
    independently after its request sequence number.
    """
    req_patterns = [re.compile(p) for p in request_markers]
    handled_patterns = [re.compile(p) for p in handled_markers]
    state = EscalationState.NONE

    ordered = sorted(
        (t for t in [*history, current] if t.call_id == current.call_id),
        key=lambda t: t.sequence_number,
    )
    for turn in ordered:
        meta = turn.metadata or {}
        if turn.speaker == Speaker.CUSTOMER and any(p.search(turn.text) for p in req_patterns):
            state = EscalationState.REQUESTED
            continue

        if state == EscalationState.NONE:
            continue

        if meta.get("handover_failed") is True or (
            turn.speaker == Speaker.AGENT and any(p.search(turn.text) for p in _ESC_FAILED_PATTERNS)
        ):
            state = EscalationState.FAILED
        elif meta.get("handover_completed") is True or (
            turn.speaker == Speaker.AGENT and any(p.search(turn.text) for p in _ESC_COMPLETED_PATTERNS)
        ):
            state = EscalationState.COMPLETED
        elif turn.speaker == Speaker.AGENT and any(p.search(turn.text) for p in _ESC_REFUSE_PATTERNS):
            state = EscalationState.REFUSED
        elif meta.get("handover_initiated") is True or (
            turn.speaker == Speaker.AGENT
            and (
                any(p.search(turn.text) for p in _ESC_TRANSFER_PATTERNS)
                or any(p.search(turn.text) for p in handled_patterns)
            )
        ):
            # Transfer initiated satisfies active handover only if not failed later
            if state != EscalationState.COMPLETED:
                state = EscalationState.TRANSFERRING
        elif turn.speaker == Speaker.AGENT and any(p.search(turn.text) for p in _ESC_ACK_PATTERNS):
            if state in (EscalationState.REQUESTED, EscalationState.FAILED):
                state = EscalationState.ACKNOWLEDGED

    return state


def _validate_card_candidate(
    text: str, start: int, end: int, rule: PolicyRuleDefinition
) -> ViolationStatus | None:
    """Validate Luhn checksum and payment-card context for card rules; returns status or None."""
    digits = re.sub(r"\D", "", text[start:end])
    min_len = rule.min_digits or 13
    max_len = rule.max_digits or 19
    if not (min_len <= len(digits) <= max_len) or not luhn_checksum_valid(digits):
        return None

    sentence, _ = _extract_sentence_and_subclause(text, start, end)
    for non_card_pat in rule.non_card_identifier_patterns:
        if re.search(non_card_pat, sentence):
            return None

    if rule.require_any_context_patterns:
        if any(re.search(pat, sentence) for pat in rule.require_any_context_patterns):
            return ViolationStatus.CONFIRMED
        return ViolationStatus.NEEDS_REVIEW
    return rule.outcome_on_match


def _evaluate_multi_chunk_boundary(
    history: list[TranscriptTurn],
    current: TranscriptTurn,
    rule: PolicyRuleDefinition,
    policy: PolicyDefinition,
    verification_state: VerificationState,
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
        if match.start() < boundary_pos < match.end():
            ctx_verdict = _evaluate_match_context(combined, match.start(), match.end(), rule)
            if ctx_verdict == "SAFE":
                continue

            outcome = ViolationStatus.NEEDS_REVIEW if ctx_verdict == "AMBIGUOUS_REVIEW" else rule.outcome_on_match

            if rule.require_luhn:
                card_status = _validate_card_candidate(combined, match.start(), match.end(), rule)
                if card_status is None:
                    continue
                outcome = card_status

            if rule.requires_prior_verification:
                if verification_state == VerificationState.VERIFICATION_CONFIRMED:
                    continue
                if verification_state in (VerificationState.CHALLENGE_ISSUED, VerificationState.RESPONSE_RECEIVED):
                    outcome = ViolationStatus.NEEDS_REVIEW

            if rule.requires_prior_customer_escalation_request:
                esc_state = compute_escalation_state(
                    history, current, rule.escalation_request_markers, rule.escalation_handled_markers
                )
                if esc_state in (EscalationState.NONE, EscalationState.COMPLETED, EscalationState.TRANSFERRING):
                    continue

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
                status=outcome,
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
        (t for t in history if t.call_id == current.call_id and t.sequence_number < current.sequence_number),
        key=lambda t: t.sequence_number,
    )
    verification_state = compute_verification_state(ordered_history, current.call_id)
    escalation_state = EscalationState.NONE

    findings: list[DeterministicFinding] = []
    seen_keys: set[tuple[str, str, int, int]] = set()

    for policy in bundle.enabled_policies():
        if policy.applicable_speaker != "both" and policy.applicable_speaker != current.speaker.value:
            continue

        for rule in policy.rules:
            if rule.requires_prior_customer_escalation_request:
                escalation_state = compute_escalation_state(
                    ordered_history,
                    current,
                    rule.escalation_request_markers,
                    rule.escalation_handled_markers,
                )

            pattern = re.compile(rule.pattern)
            matched_in_current = False

            for match in pattern.finditer(current.text):
                matched_in_current = True
                start, end = match.start(), match.end()

                ctx_verdict = _evaluate_match_context(current.text, start, end, rule)
                if ctx_verdict == "SAFE":
                    continue

                outcome = (
                    ViolationStatus.NEEDS_REVIEW if ctx_verdict == "AMBIGUOUS_REVIEW" else rule.outcome_on_match
                )

                if rule.require_luhn:
                    card_status = _validate_card_candidate(current.text, start, end, rule)
                    if card_status is None:
                        continue
                    outcome = card_status

                if rule.requires_prior_verification:
                    if verification_state == VerificationState.VERIFICATION_CONFIRMED:
                        continue
                    if verification_state in (
                        VerificationState.CHALLENGE_ISSUED,
                        VerificationState.RESPONSE_RECEIVED,
                    ):
                        # Incomplete/unconfirmed verification cannot mark compliant or confirm willful bypass
                        outcome = ViolationStatus.NEEDS_REVIEW
                    else:
                        outcome = ViolationStatus.CONFIRMED

                if rule.requires_prior_customer_escalation_request:
                    if escalation_state in (
                        EscalationState.NONE,
                        EscalationState.COMPLETED,
                        EscalationState.TRANSFERRING,
                    ):
                        continue
                    if escalation_state in (EscalationState.FAILED, EscalationState.REFUSED):
                        outcome = ViolationStatus.CONFIRMED

                if (
                    outcome == ViolationStatus.NEEDS_REVIEW
                    and rule.confirmed_if_context_matches
                    and ctx_verdict != "AMBIGUOUS_REVIEW"
                ):
                    sentence, _ = _extract_sentence_and_subclause(current.text, start, end)
                    if any(re.search(pat, sentence) for pat in rule.confirmed_if_context_matches):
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
                boundary_finding = _evaluate_multi_chunk_boundary(
                    ordered_history, current, rule, policy, verification_state
                )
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
        verification_state=verification_state,
        escalation_state=escalation_state,
    )
