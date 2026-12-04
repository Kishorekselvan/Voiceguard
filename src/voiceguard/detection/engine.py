"""Deterministic contextual, state-machine, and Luhn-validated policy rule engine."""

import re
from dataclasses import dataclass, field
from datetime import UTC, datetime
from enum import StrEnum
from typing import Any

from voiceguard.policies.registry import PolicyBundle, PolicyDefinition, PolicyRuleDefinition
from voiceguard.schemas.events import (
    AuditStatus,
    DetectionMethod,
    Speaker,
    ViolationSeverity,
    ViolationStatus,
    WorkflowEventType,
)


class VerificationState(StrEnum):
    NOT_STARTED = "NOT_STARTED"
    CHALLENGE_ISSUED = "CHALLENGE_ISSUED"
    RESPONSE_RECEIVED = "RESPONSE_RECEIVED"
    VERIFICATION_CONFIRMED = "VERIFICATION_CONFIRMED"
    VERIFICATION_FAILED = "VERIFICATION_FAILED"
    EXPIRED = "EXPIRED"


class EscalationState(StrEnum):
    NONE = "NONE"
    REQUESTED = "REQUESTED"
    INITIATED = "INITIATED"
    ACCEPTED = "ACCEPTED"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"
    REFUSED = "REFUSED"


_TRUSTED_WORKFLOW_ROLES = frozenset({"workflow", "reviewer"})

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
_LOCAL_CLAUSE_SPLIT_RE = re.compile(
    r",?\s+\b(?:but|however|yet|and|while|whereas|plus|also)\b\s+|,\s+|;\s*",
    re.IGNORECASE,
)

# P03 transcript patterns (can issue/fail challenges or record customer utterance, NEVER confirm!)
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

# P07 transcript patterns (only requests and explicit refusals come from transcript text)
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
class TrustedWorkflowEvent:
    """Authenticated workflow-engine state transition (distinct from untrusted transcript turns)."""

    external_event_id: str
    call_id: str
    event_type: WorkflowEventType
    actor_role: str
    actor_id: str
    provenance: str
    occurred_at: datetime
    verification_session_id: str | None = None
    verification_generation: int | None = None
    permitted_actions: tuple[str, ...] = ("account_disclosure",)
    expires_at: datetime | None = None
    target_agent_id: str | None = None


@dataclass
class VerificationContext:
    """Tracks generation-scoped verification state and auditable transition history."""

    state: VerificationState = VerificationState.NOT_STARTED
    call_id: str = ""
    session_id: str | None = None
    generation: int = 0
    permitted_actions: tuple[str, ...] = ()
    expires_at: datetime | None = None
    transitions: list[str] = field(default_factory=list)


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
    verification_generation: int = 0
    verification_session_id: str | None = None
    escalation_state: EscalationState = EscalationState.NONE


def luhn_checksum_valid(digits: str) -> bool:
    """Validate payment card number using the Luhn mod-10 algorithm."""
    if not digits.isdigit() or len(digits) < 13 or len(digits) > 19:
        return False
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


def _extract_local_clause_and_prefix(text: str, start: int, end: int) -> tuple[str, str]:
    """Return (local_clause, immediate_prefix_before_candidate) for card vs identifier disambiguation."""
    sentence, _ = _extract_sentence_and_subclause(text, start, end)
    sentence_idx = text.find(sentence)
    sentence_start = max(0, sentence_idx)
    clauses = _iter_span_parts(sentence, _LOCAL_CLAUSE_SPLIT_RE, base_offset=sentence_start)
    for c_start, c_end, c_text in clauses:
        if c_start <= start and end <= c_end:
            prefix_start = max(c_start, start - 50)
            return c_text, text[prefix_start:start]
    prefix_start = max(0, start - 50)
    return sentence, text[prefix_start:start]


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

    for safe_pat in rule.safe_context_patterns:
        if re.search(safe_pat, subclause):
            return "SAFE"

    return "VIOLATION"


def _as_utc(dt: datetime) -> datetime:
    return dt.replace(tzinfo=UTC) if dt.tzinfo is None else dt.astimezone(UTC)


def compute_verification_context(
    history: list[TranscriptTurn],
    call_id: str,
    workflow_events: list[TrustedWorkflowEvent] | None = None,
    as_of: datetime | None = None,
    required_action: str = "account_disclosure",
) -> VerificationContext:
    """Compute trusted, generation-scoped verification state for P03.

    - Completely ignores untrusted TranscriptTurn metadata.
    - Ordinary transcript text can initiate a challenge (new generation) or mark failure,
      but can NEVER transition into VERIFICATION_CONFIRMED.
    - Only authenticated TrustedWorkflowEvent records (actor_role in {'workflow', 'reviewer'})
      with valid state transitions can confirm verification within active session/generation/expiry.
    """
    ctx = VerificationContext(call_id=call_id)
    seen_external_ids: set[str] = set()
    as_of_utc = _as_utc(as_of) if as_of is not None else None

    timeline: list[tuple[datetime, int, str, Any]] = []
    for turn in history:
        t_ts = _as_utc(turn.timestamp)
        if turn.call_id == call_id and (as_of_utc is None or t_ts <= as_of_utc):
            timeline.append((t_ts, 0, "TURN", turn))
    for wf in workflow_events or []:
        wf_ts = _as_utc(wf.occurred_at)
        if wf.call_id == call_id and (as_of_utc is None or wf_ts <= as_of_utc):
            timeline.append((wf_ts, 1, "WORKFLOW", wf))

    timeline.sort(key=lambda item: (item[0], item[1]))

    for _ts, _prio, kind, item in timeline:
        if kind == "TURN":
            turn: TranscriptTurn = item
            if turn.speaker == Speaker.AGENT:
                if any(p.search(turn.text) for p in _VERIFICATION_FAILURE_PATTERNS):
                    ctx.state = VerificationState.VERIFICATION_FAILED
                    ctx.permitted_actions = ()
                    ctx.transitions.append(f"turn:{turn.sequence_number}->VERIFICATION_FAILED")
                elif any(p.search(turn.text) for p in _CHALLENGE_PATTERNS):
                    # A new verification challenge always opens a new generation and revokes prior confirmation.
                    ctx.generation += 1
                    ctx.session_id = f"{call_id}:gen-{ctx.generation}"
                    ctx.state = VerificationState.CHALLENGE_ISSUED
                    ctx.permitted_actions = ()
                    ctx.expires_at = None
                    ctx.transitions.append(f"turn:{turn.sequence_number}->CHALLENGE_ISSUED(gen={ctx.generation})")
            elif turn.speaker == Speaker.CUSTOMER:
                if ctx.state == VerificationState.CHALLENGE_ISSUED and any(
                    p.search(turn.text) for p in _CUSTOMER_RESPONSE_PATTERNS
                ):
                    ctx.state = VerificationState.RESPONSE_RECEIVED
                    ctx.transitions.append(f"turn:{turn.sequence_number}->RESPONSE_RECEIVED")
            continue

        wf: TrustedWorkflowEvent = item
        if wf.actor_role not in _TRUSTED_WORKFLOW_ROLES:
            ctx.transitions.append(f"wf:{wf.external_event_id}:REJECTED_UNAUTHORIZED({wf.actor_role})")
            continue
        if wf.external_event_id in seen_external_ids:
            ctx.transitions.append(f"wf:{wf.external_event_id}:DUPLICATE_IGNORED")
            continue
        seen_external_ids.add(wf.external_event_id)

        if wf.event_type == WorkflowEventType.VERIFICATION_CHALLENGE:
            # Duplicate challenge targeting same active session stays idempotent
            if (
                wf.verification_session_id
                and wf.verification_session_id == ctx.session_id
                and ctx.state == VerificationState.CHALLENGE_ISSUED
            ):
                ctx.transitions.append(f"wf:{wf.external_event_id}:DUPLICATE_CHALLENGE_IGNORED")
                continue
            next_gen = wf.verification_generation if wf.verification_generation is not None else ctx.generation + 1
            if next_gen <= ctx.generation:
                ctx.transitions.append(f"wf:{wf.external_event_id}:STALE_GENERATION_REJECTED")
                continue
            ctx.generation = next_gen
            ctx.session_id = wf.verification_session_id or f"{call_id}:gen-{ctx.generation}"
            ctx.state = VerificationState.CHALLENGE_ISSUED
            ctx.permitted_actions = ()
            ctx.expires_at = _as_utc(wf.expires_at) if wf.expires_at is not None else None
            ctx.transitions.append(f"wf:{wf.external_event_id}->CHALLENGE_ISSUED(gen={ctx.generation})")

        elif wf.event_type == WorkflowEventType.VERIFICATION_CONFIRMED:
            # Reject invalid / out-of-order transitions: must have active challenge/response!
            if ctx.state not in (VerificationState.CHALLENGE_ISSUED, VerificationState.RESPONSE_RECEIVED):
                ctx.transitions.append(
                    f"wf:{wf.external_event_id}:INVALID_TRANSITION_FROM({ctx.state.value})_REJECTED"
                )
                continue
            if not wf.verification_session_id or wf.verification_generation is None:
                ctx.transitions.append(f"wf:{wf.external_event_id}:MISSING_SESSION_OR_GEN_REJECTED")
                continue
            if wf.verification_generation != ctx.generation:
                ctx.transitions.append(f"wf:{wf.external_event_id}:GENERATION_MISMATCH_REJECTED")
                continue
            if not ctx.session_id or wf.verification_session_id != ctx.session_id:
                ctx.transitions.append(f"wf:{wf.external_event_id}:SESSION_MISMATCH_REJECTED")
                continue
            if wf.expires_at is not None:
                conf_exp = _as_utc(wf.expires_at)
                ctx.expires_at = min(ctx.expires_at, conf_exp) if ctx.expires_at is not None else conf_exp
            if ctx.expires_at is not None and as_of_utc is not None and ctx.expires_at <= as_of_utc:
                ctx.state = VerificationState.EXPIRED
                ctx.permitted_actions = ()
                ctx.transitions.append(f"wf:{wf.external_event_id}->EXPIRED")
                continue
            ctx.state = VerificationState.VERIFICATION_CONFIRMED
            ctx.permitted_actions = wf.permitted_actions or ("account_disclosure",)
            ctx.transitions.append(f"wf:{wf.external_event_id}->VERIFICATION_CONFIRMED(gen={ctx.generation})")

        elif wf.event_type == WorkflowEventType.VERIFICATION_FAILED:
            if ctx.state not in (
                VerificationState.CHALLENGE_ISSUED,
                VerificationState.RESPONSE_RECEIVED,
                VerificationState.NOT_STARTED,
            ):
                ctx.transitions.append(
                    f"wf:{wf.external_event_id}:INVALID_FAILURE_FROM({ctx.state.value})_REJECTED"
                )
                continue
            if ctx.generation > 0:
                if (
                    not wf.verification_session_id
                    or wf.verification_generation is None
                    or wf.verification_generation != ctx.generation
                    or wf.verification_session_id != ctx.session_id
                ):
                    ctx.transitions.append(f"wf:{wf.external_event_id}:STALE_OR_MISMATCHED_FAILURE_REJECTED")
                    continue
            ctx.state = VerificationState.VERIFICATION_FAILED
            ctx.permitted_actions = ()
            ctx.transitions.append(f"wf:{wf.external_event_id}->VERIFICATION_FAILED")

        elif wf.event_type == WorkflowEventType.VERIFICATION_EXPIRED:
            if ctx.state not in (
                VerificationState.CHALLENGE_ISSUED,
                VerificationState.RESPONSE_RECEIVED,
                VerificationState.VERIFICATION_CONFIRMED,
            ):
                ctx.transitions.append(
                    f"wf:{wf.external_event_id}:INVALID_EXPIRY_FROM({ctx.state.value})_REJECTED"
                )
                continue
            if (
                not wf.verification_session_id
                or wf.verification_generation is None
                or wf.verification_generation != ctx.generation
                or wf.verification_session_id != ctx.session_id
            ):
                ctx.transitions.append(f"wf:{wf.external_event_id}:STALE_OR_MISMATCHED_EXPIRY_REJECTED")
                continue
            ctx.state = VerificationState.EXPIRED
            ctx.permitted_actions = ()
            ctx.transitions.append(f"wf:{wf.external_event_id}->EXPIRED")

    # Enforce expiration at evaluation timestamp and action scoping
    if ctx.state == VerificationState.VERIFICATION_CONFIRMED:
        if ctx.expires_at is not None and as_of_utc is not None and ctx.expires_at <= as_of_utc:
            ctx.state = VerificationState.EXPIRED
            ctx.permitted_actions = ()
            ctx.transitions.append("expiry_check->EXPIRED")
        elif required_action and "*" not in ctx.permitted_actions and required_action not in ctx.permitted_actions:
            ctx.state = VerificationState.NOT_STARTED
            ctx.transitions.append(f"action_scope_denied({required_action})")

    return ctx


def compute_verification_state(
    history: list[TranscriptTurn],
    call_id: str,
    workflow_events: list[TrustedWorkflowEvent] | None = None,
    as_of: datetime | None = None,
) -> VerificationState:
    """Return current VerificationState for a call strictly via trusted workflow + challenge rules."""
    return compute_verification_context(history, call_id, workflow_events=workflow_events, as_of=as_of).state


def compute_escalation_state(
    history: list[TranscriptTurn],
    current: TranscriptTurn,
    request_markers: list[str],
    workflow_events: list[TrustedWorkflowEvent] | None = None,
    as_of: datetime | None = None,
) -> EscalationState:
    """Trusted workflow-driven P07 escalation state machine.

    - Customer speech requesting escalation or HANDOVER_REQUESTED opens/resets EscalationState.REQUESTED.
    - Agent explicit refusal sets REFUSED.
    - Untrusted metadata and transcript claims ("handover completed", "transferring you") NEVER mark
      escalation completed or transferred; only authenticated TrustedWorkflowEvent transitions do.
    """
    req_patterns = [re.compile(p) for p in request_markers]
    state = EscalationState.NONE
    seen_external_ids: set[str] = set()

    cutoff_ts = _as_utc(as_of) if as_of is not None else _as_utc(current.timestamp)
    timeline: list[tuple[datetime, int, str, Any]] = []
    seen_turn_ids: set[str] = set()
    for turn in [*history, current]:
        if turn.call_id == current.call_id and turn.event_id not in seen_turn_ids:
            seen_turn_ids.add(turn.event_id)
            turn_ts = _as_utc(turn.timestamp)
            if turn_ts <= cutoff_ts:
                timeline.append((turn_ts, 0, "TURN", turn))
    for wf in workflow_events or []:
        wf_ts = _as_utc(wf.occurred_at)
        if wf.call_id == current.call_id and wf_ts <= cutoff_ts:
            timeline.append((wf_ts, 1, "WORKFLOW", wf))

    timeline.sort(key=lambda item: (item[0], item[1]))

    for _ts, _prio, kind, item in timeline:
        if kind == "TURN":
            turn: TranscriptTurn = item
            if turn.speaker == Speaker.CUSTOMER and any(p.search(turn.text) for p in req_patterns):
                state = EscalationState.REQUESTED
            elif state != EscalationState.NONE and turn.speaker == Speaker.AGENT:
                if any(p.search(turn.text) for p in _ESC_REFUSE_PATTERNS):
                    state = EscalationState.REFUSED
            continue

        wf: TrustedWorkflowEvent = item
        if wf.actor_role not in _TRUSTED_WORKFLOW_ROLES:
            continue
        if wf.external_event_id in seen_external_ids:
            continue
        seen_external_ids.add(wf.external_event_id)

        if wf.event_type == WorkflowEventType.HANDOVER_REQUESTED:
            state = EscalationState.REQUESTED
        elif wf.event_type == WorkflowEventType.HANDOVER_INITIATED:
            if state in (EscalationState.REQUESTED, EscalationState.FAILED):
                state = EscalationState.INITIATED
        elif wf.event_type == WorkflowEventType.HANDOVER_ACCEPTED:
            if state == EscalationState.INITIATED:
                state = EscalationState.ACCEPTED
        elif wf.event_type == WorkflowEventType.HANDOVER_COMPLETED:
            if state in (EscalationState.INITIATED, EscalationState.ACCEPTED):
                state = EscalationState.COMPLETED
        elif wf.event_type == WorkflowEventType.HANDOVER_FAILED:
            if state in (EscalationState.REQUESTED, EscalationState.INITIATED, EscalationState.ACCEPTED):
                state = EscalationState.FAILED

    return state


def _validate_card_candidate(
    text: str, start: int, end: int, rule: PolicyRuleDefinition
) -> ViolationStatus | None:
    """Validate Luhn checksum and local clause context for payment-card candidates."""
    raw_span = text[start:end]
    # Reject explicitly international telephone formatted strings (+91..., +1-...)
    if start > 0 and text[start - 1] == "+":
        return None

    digits = re.sub(r"\D", "", raw_span)
    min_len = rule.min_digits or 13
    max_len = rule.max_digits or 19
    if not (min_len <= len(digits) <= max_len) or not luhn_checksum_valid(digits):
        return None

    local_clause, immediate_prefix = _extract_local_clause_and_prefix(text, start, end)

    # Disambiguate against non-card identifiers strictly inside the local clause / immediate label prefix!
    for non_card_pat in rule.non_card_identifier_patterns:
        if re.search(non_card_pat, local_clause) or re.search(non_card_pat, immediate_prefix):
            return None

    if rule.require_any_context_patterns:
        if any(re.search(pat, local_clause) for pat in rule.require_any_context_patterns):
            return ViolationStatus.CONFIRMED
        return ViolationStatus.NEEDS_REVIEW
    return rule.outcome_on_match


def _evaluate_multi_chunk_boundary(
    history: list[TranscriptTurn],
    current: TranscriptTurn,
    rule: PolicyRuleDefinition,
    policy: PolicyDefinition,
    verification_state: VerificationState,
    workflow_events: list[TrustedWorkflowEvent] | None,
) -> DeterministicFinding | None:
    """Catch phrases or card numbers split across consecutive chunks from the same speaker."""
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
                else:
                    outcome = ViolationStatus.CONFIRMED

            if rule.requires_prior_customer_escalation_request:
                esc_state = compute_escalation_state(
                    history, current, rule.escalation_request_markers, workflow_events=workflow_events
                )
                if esc_state in (EscalationState.NONE, EscalationState.COMPLETED):
                    continue
                if esc_state in (EscalationState.FAILED, EscalationState.REFUSED):
                    outcome = ViolationStatus.CONFIRMED
                else:
                    outcome = ViolationStatus.NEEDS_REVIEW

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
    workflow_events: list[TrustedWorkflowEvent] | None = None,
) -> DeterministicEvaluationResult:
    """Run all enabled policies against the current turn, history, and authenticated workflow events."""
    ordered_history = sorted(
        (t for t in history if t.call_id == current.call_id and t.sequence_number < current.sequence_number),
        key=lambda t: t.sequence_number,
    )
    ver_ctx = compute_verification_context(
        ordered_history,
        current.call_id,
        workflow_events=workflow_events,
        as_of=current.timestamp,
    )
    verification_state = ver_ctx.state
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
                    workflow_events=workflow_events,
                )

            pattern = re.compile(rule.pattern)
            valid_finding_in_current = False

            for match in pattern.finditer(current.text):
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
                        outcome = ViolationStatus.NEEDS_REVIEW
                    else:
                        outcome = ViolationStatus.CONFIRMED

                if rule.requires_prior_customer_escalation_request:
                    if escalation_state in (EscalationState.NONE, EscalationState.COMPLETED):
                        continue
                    if escalation_state in (EscalationState.FAILED, EscalationState.REFUSED):
                        outcome = ViolationStatus.CONFIRMED
                    else:
                        outcome = ViolationStatus.NEEDS_REVIEW

                if (
                    outcome == ViolationStatus.NEEDS_REVIEW
                    and rule.confirmed_if_context_matches
                    and ctx_verdict != "AMBIGUOUS_REVIEW"
                ):
                    _, subclause = _extract_sentence_and_subclause(current.text, start, end)
                    if any(re.search(pat, subclause) for pat in rule.confirmed_if_context_matches):
                        outcome = ViolationStatus.CONFIRMED

                valid_finding_in_current = True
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

            if not valid_finding_in_current:
                boundary_finding = _evaluate_multi_chunk_boundary(
                    ordered_history,
                    current,
                    rule,
                    policy,
                    verification_state,
                    workflow_events,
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
        status = AuditStatus.NON_COMPLIANT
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
        verification_generation=ver_ctx.generation,
        verification_session_id=ver_ctx.session_id,
        escalation_state=escalation_state,
    )
