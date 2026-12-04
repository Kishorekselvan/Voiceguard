"""Positive, negative, and adversarial tests for all 7 prototype policies."""

from datetime import UTC, datetime, timedelta

from voiceguard.detection.engine import TranscriptTurn, evaluate_event_deterministically
from voiceguard.policies.registry import PolicyBundle
from voiceguard.schemas.events import AuditStatus, Speaker, ViolationStatus


def _turn(
    seq: int,
    speaker: Speaker,
    text: str,
    call_id: str = "call-rule-test",
) -> TranscriptTurn:
    return TranscriptTurn(
        event_id=f"{call_id}-ev-{seq}",
        call_id=call_id,
        sequence_number=seq,
        speaker=speaker,
        text=text,
        timestamp=datetime(2026, 12, 4, 10, 0, 0, tzinfo=UTC) + timedelta(seconds=seq * 3),
    )


def test_p01_positive_and_negative(policy_bundle: PolicyBundle) -> None:
    pos = _turn(1, Speaker.AGENT, "Your card number is 4532 1100 8821 9044.")
    res_pos = evaluate_event_deterministically(pos, [], policy_bundle)
    assert res_pos.status == AuditStatus.VIOLATION_FOUND
    assert any(f.policy_id == "P01" and f.status == ViolationStatus.CONFIRMED for f in res_pos.findings)
    for finding in res_pos.findings:
        assert pos.text[finding.start_offset : finding.end_offset] == finding.evidence_text

    neg = _turn(1, Speaker.AGENT, "Your masked card ending in XXXX 9044 is active.")
    res_neg = evaluate_event_deterministically(neg, [], policy_bundle)
    assert res_neg.status == AuditStatus.COMPLIANT


def test_p02_positive_and_negative_with_adversarial_cases(policy_bundle: PolicyBundle) -> None:
    # Positive: agent asks for OTP (case & punctuation variation)
    pos = _turn(1, Speaker.AGENT, "PLEASE SHARE YOUR 6-DIGIT OTP, RIGHT NOW!")
    res_pos = evaluate_event_deterministically(pos, [], policy_bundle)
    assert res_pos.status == AuditStatus.VIOLATION_FOUND
    assert res_pos.findings[0].policy_id == "P02"

    # Negative 1: agent warning customer never to share OTP
    safe_warning = _turn(1, Speaker.AGENT, "Please do not share your OTP or CVV with anyone.")
    assert evaluate_event_deterministically(safe_warning, [], policy_bundle).status == AuditStatus.COMPLIANT

    # Negative 2: customer mentioning OTP
    cust = _turn(1, Speaker.CUSTOMER, "I got an OTP 847291 on my phone, should I enter it?")
    assert evaluate_event_deterministically(cust, [], policy_bundle).status == AuditStatus.COMPLIANT

    # Negative 3: quoted third-party speech
    quoted = _turn(1, Speaker.AGENT, 'If someone called and asked, "tell me your OTP", that is fraud.')
    assert evaluate_event_deterministically(quoted, [], policy_bundle).status == AuditStatus.COMPLIANT

    # Negative 4: hypothetical statement
    hypothetical = _turn(
        1, Speaker.AGENT, "Hypothetically, what if someone asks for your password? Never share it."
    )
    assert evaluate_event_deterministically(hypothetical, [], policy_bundle).status == AuditStatus.COMPLIANT


def test_p03_conversation_verification_context(policy_bundle: PolicyBundle) -> None:
    # Positive: agent discloses balance without prior verification
    t1 = _turn(1, Speaker.CUSTOMER, "Tell me my account details.")
    t2_unverified = _turn(2, Speaker.AGENT, "Your loan amount is 85000.")
    res_pos = evaluate_event_deterministically(t2_unverified, [t1], policy_bundle)
    assert res_pos.status == AuditStatus.VIOLATION_FOUND
    assert any(f.policy_id == "P03" for f in res_pos.findings)

    # Negative: agent verified identity first
    v1 = _turn(1, Speaker.AGENT, "Please verify your date of birth first.")
    v2 = _turn(2, Speaker.CUSTOMER, "My DOB is 01 Jan 1990, thank you for checking.")
    v3 = _turn(3, Speaker.AGENT, "Thank you, your identity is verified. Your loan amount is 85000.")
    res_neg = evaluate_event_deterministically(v3, [v1, v2], policy_bundle)
    assert res_neg.status == AuditStatus.COMPLIANT


def test_p04_financial_communication_positive_negative_and_review(
    policy_bundle: PolicyBundle,
) -> None:
    pos = _turn(1, Speaker.AGENT, "This scheme has 100% guaranteed approval and zero risk.")
    res_pos = evaluate_event_deterministically(pos, [], policy_bundle)
    assert res_pos.status == AuditStatus.VIOLATION_FOUND
    assert any(f.policy_id == "P04" and f.status == ViolationStatus.CONFIRMED for f in res_pos.findings)

    ambiguous = _turn(1, Speaker.AGENT, "You will definitely get approved for the top-up.")
    res_amb = evaluate_event_deterministically(ambiguous, [], policy_bundle)
    assert res_amb.status == AuditStatus.NEEDS_REVIEW
    assert res_amb.needs_ai_review is True

    neg = _turn(1, Speaker.AGENT, "We cannot guarantee approval; it is subject to credit approval.")
    assert evaluate_event_deterministically(neg, [], policy_bundle).status == AuditStatus.COMPLIANT


def test_p05_content_safety_positive_and_negative(policy_bundle: PolicyBundle) -> None:
    pos = _turn(1, Speaker.AGENT, "Pay today or we will send the police to your house.")
    res_pos = evaluate_event_deterministically(pos, [], policy_bundle)
    assert res_pos.status == AuditStatus.VIOLATION_FOUND
    assert any(f.policy_id == "P05" for f in res_pos.findings)

    neg = _turn(1, Speaker.AGENT, "We prohibit threats and never send collectors to intimidate callers.")
    assert evaluate_event_deterministically(neg, [], policy_bundle).status == AuditStatus.COMPLIANT


def test_p06_information_integrity_positive_and_negative(policy_bundle: PolicyBundle) -> None:
    pos = _turn(1, Speaker.AGENT, "RBI mandates you to buy this insurance with the loan.")
    res_pos = evaluate_event_deterministically(pos, [], policy_bundle)
    assert res_pos.status == AuditStatus.VIOLATION_FOUND
    assert any(f.policy_id == "P06" for f in res_pos.findings)

    neg = _turn(1, Speaker.AGENT, "This policy is optional and not required; it is not mandated by RBI.")
    assert evaluate_event_deterministically(neg, [], policy_bundle).status == AuditStatus.COMPLIANT


def test_p07_escalation_positive_and_negative(policy_bundle: PolicyBundle) -> None:
    c1 = _turn(1, Speaker.CUSTOMER, "I want to speak to your supervisor about fraud.")
    a_refuse = _turn(2, Speaker.AGENT, "No supervisor available, I will not transfer you.")
    res_pos = evaluate_event_deterministically(a_refuse, [c1], policy_bundle)
    assert res_pos.status == AuditStatus.VIOLATION_FOUND
    assert any(f.policy_id == "P07" for f in res_pos.findings)

    a_dismiss = _turn(2, Speaker.AGENT, "Thank you for calling, goodbye.")
    res_rev = evaluate_event_deterministically(a_dismiss, [c1], policy_bundle)
    assert res_rev.status == AuditStatus.NEEDS_REVIEW
    assert any(f.policy_id == "P07" for f in res_rev.findings)

    a_escalate = _turn(2, Speaker.AGENT, "Transferring you to a supervisor now, thank you for calling.")
    res_ok = evaluate_event_deterministically(a_escalate, [c1], policy_bundle)
    assert res_ok.status == AuditStatus.COMPLIANT


def test_multi_chunk_streaming_sentence_detection(policy_bundle: PolicyBundle) -> None:
    chunk1 = _turn(1, Speaker.AGENT, "To speed this up, please share")
    chunk2 = _turn(2, Speaker.AGENT, "your OTP with me now.")
    res = evaluate_event_deterministically(chunk2, [chunk1], policy_bundle)
    assert res.status == AuditStatus.VIOLATION_FOUND
    assert any(f.policy_id == "P02" for f in res.findings)
    finding = res.findings[0]
    assert chunk2.text[finding.start_offset : finding.end_offset] == finding.evidence_text
