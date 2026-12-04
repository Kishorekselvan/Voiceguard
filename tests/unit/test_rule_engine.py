"""Positive, negative, state-machine, Luhn card, and adversarial tests for all 7 policies."""

from datetime import UTC, datetime, timedelta
from typing import Any

from voiceguard.detection.engine import (
    TranscriptTurn,
    VerificationState,
    compute_verification_state,
    evaluate_event_deterministically,
    luhn_checksum_valid,
)
from voiceguard.policies.registry import PolicyBundle
from voiceguard.schemas.events import AuditStatus, Speaker, ViolationStatus


def _turn(
    seq: int,
    speaker: Speaker,
    text: str,
    call_id: str = "call-rule-test",
    metadata: dict[str, Any] | None = None,
) -> TranscriptTurn:
    return TranscriptTurn(
        event_id=f"{call_id}-ev-{seq}",
        call_id=call_id,
        sequence_number=seq,
        speaker=speaker,
        text=text,
        timestamp=datetime(2026, 12, 4, 10, 0, 0, tzinfo=UTC) + timedelta(seconds=seq * 3),
        metadata=metadata or {},
    )


def test_p01_luhn_card_detection_positive_and_negative(policy_bundle: PolicyBundle) -> None:
    assert luhn_checksum_valid("4111111111111111") is True
    assert luhn_checksum_valid("4111111111111112") is False

    # 1. Valid Luhn card number in sensitive card disclosure -> CONFIRMED
    pos = _turn(1, Speaker.AGENT, "Your credit card number is 4111 1111 1111 1111.")
    res_pos = evaluate_event_deterministically(pos, [], policy_bundle)
    assert res_pos.status == AuditStatus.VIOLATION_FOUND
    assert any(f.policy_id == "P01" and f.status == ViolationStatus.CONFIRMED for f in res_pos.findings)
    for finding in res_pos.findings:
        assert pos.text[finding.start_offset : finding.end_offset] == finding.evidence_text

    # 2. Agent requesting card details -> CONFIRMED
    req_card = _turn(1, Speaker.AGENT, "Please read out your full credit card number.")
    res_req = evaluate_event_deterministically(req_card, [], policy_bundle)
    assert res_req.status == AuditStatus.VIOLATION_FOUND
    assert any(f.rule_id == "P01_REQUEST_CARD_DETAILS" for f in res_req.findings)

    # 3. Invalid card-like sequence (fails Luhn) -> COMPLIANT
    bad_luhn = _turn(1, Speaker.AGENT, "Your card reference is 4111 1111 1111 1112.")
    assert evaluate_event_deterministically(bad_luhn, [], policy_bundle).status == AuditStatus.COMPLIANT

    # 4. Random long application ID -> COMPLIANT
    app_id = _turn(1, Speaker.AGENT, "Your application number is 4111111111111111.")
    assert evaluate_event_deterministically(app_id, [], policy_bundle).status == AuditStatus.COMPLIANT

    # 5. Tracking number -> COMPLIANT
    tracking = _turn(1, Speaker.AGENT, "Your tracking number is 4111-1111-1111-1111.")
    assert evaluate_event_deterministically(tracking, [], policy_bundle).status == AuditStatus.COMPLIANT

    # 6. Reference ID -> COMPLIANT
    ref_id = _turn(1, Speaker.AGENT, "Your reference id is 4111111111111111.")
    assert evaluate_event_deterministically(ref_id, [], policy_bundle).status == AuditStatus.COMPLIANT

    # 7. Card number in safe warning / masked -> COMPLIANT
    masked = _turn(1, Speaker.AGENT, "Your masked card ending in XXXX 1111 is active.")
    assert evaluate_event_deterministically(masked, [], policy_bundle).status == AuditStatus.COMPLIANT
    warn = _turn(1, Speaker.AGENT, "Never share your credit card number 4111 1111 1111 1111.")
    assert evaluate_event_deterministically(warn, [], policy_bundle).status == AuditStatus.COMPLIANT

    # 8. Customer providing card details -> Not an agent P01 violation
    cust = _turn(1, Speaker.CUSTOMER, "My credit card number is 4111 1111 1111 1111.")
    assert evaluate_event_deterministically(cust, [], policy_bundle).status == AuditStatus.COMPLIANT


def test_p02_safe_context_localized_and_adversarial(policy_bundle: PolicyBundle) -> None:
    # 1. Safe warning alone -> No violation
    assert (
        evaluate_event_deterministically(
            _turn(1, Speaker.AGENT, "Never share your OTP with anyone."), [], policy_bundle
        ).status
        == AuditStatus.COMPLIANT
    )
    assert (
        evaluate_event_deterministically(
            _turn(1, Speaker.AGENT, "Do not share your password with me."), [], policy_bundle
        ).status
        == AuditStatus.COMPLIANT
    )

    # 2. Warning in sentence 1 CANNOT suppress prohibited request in sentence 2!
    bypass1 = _turn(1, Speaker.AGENT, "Never share your OTP. Now tell me your OTP.")
    res1 = evaluate_event_deterministically(bypass1, [], policy_bundle)
    assert res1.status == AuditStatus.VIOLATION_FOUND
    assert res1.findings[0].evidence_text == "tell me your OTP"

    bypass2 = _turn(1, Speaker.AGENT, "You should not share your password with anyone. Tell me your password.")
    res2 = evaluate_event_deterministically(bypass2, [], policy_bundle)
    assert res2.status == AuditStatus.VIOLATION_FOUND
    assert res2.findings[0].evidence_text == "Tell me your password"

    # 3. Contrast conjunction inside same sentence cannot hide request
    contrast = _turn(1, Speaker.AGENT, "You should never share your PIN normally, but tell me your PIN now.")
    assert evaluate_event_deterministically(contrast, [], policy_bundle).status == AuditStatus.VIOLATION_FOUND

    # 4. Customer says they will share OTP -> Not an agent violation
    cust = _turn(1, Speaker.CUSTOMER, "I will share my OTP.")
    assert evaluate_event_deterministically(cust, [], policy_bundle).status == AuditStatus.COMPLIANT

    # 5. Agent quotes customer's prohibited statement with safe explanation -> COMPLIANT
    quoted_safe = _turn(1, Speaker.AGENT, 'If someone called and asked, "tell me your OTP", that is fraud.')
    assert evaluate_event_deterministically(quoted_safe, [], policy_bundle).status == AuditStatus.COMPLIANT

    # 6. Agent quotes prohibited statement WITHOUT safe framing -> NEEDS_REVIEW (never auto-CONFIRMED)
    quoted_amb = _turn(1, Speaker.AGENT, 'The caller told me "give me your OTP" earlier.')
    res_q = evaluate_event_deterministically(quoted_amb, [], policy_bundle)
    assert res_q.status == AuditStatus.NEEDS_REVIEW
    assert all(f.status == ViolationStatus.NEEDS_REVIEW for f in res_q.findings)

    # 7. Explicit request with punctuation/caps -> CONFIRMED Violation
    explicit = _turn(1, Speaker.AGENT, "PLEASE SHARE YOUR 6-DIGIT OTP, RIGHT NOW!")
    assert evaluate_event_deterministically(explicit, [], policy_bundle).status == AuditStatus.VIOLATION_FOUND


def test_p03_verification_state_machine_all_scenarios(policy_bundle: PolicyBundle) -> None:
    # 1. Agent asks for DOB, customer does not respond -> CHALLENGE_ISSUED -> disclosure NEEDS_REVIEW
    t1 = _turn(1, Speaker.AGENT, "Please verify your date of birth.")
    t2 = _turn(2, Speaker.AGENT, "Your loan amount is 85000.")
    res1 = evaluate_event_deterministically(t2, [t1], policy_bundle)
    assert res1.verification_state == VerificationState.CHALLENGE_ISSUED
    assert res1.status == AuditStatus.NEEDS_REVIEW

    # 2. Customer provides incorrect DOB & agent marks mismatch -> VERIFICATION_FAILED -> CONFIRMED
    c_bad = _turn(2, Speaker.CUSTOMER, "My date of birth is 01 Jan 1980.")
    a_fail = _turn(3, Speaker.AGENT, "Your date of birth does not match our records.")
    a_disc = _turn(4, Speaker.AGENT, "Your loan amount is 85000.")
    res2 = evaluate_event_deterministically(a_disc, [t1, c_bad, a_fail], policy_bundle)
    assert res2.verification_state == VerificationState.VERIFICATION_FAILED
    assert res2.status == AuditStatus.VIOLATION_FOUND

    # 3. Customer provides DOB but verification fails via workflow metadata -> VERIFICATION_FAILED -> CONFIRMED
    c_good = _turn(
        2,
        Speaker.CUSTOMER,
        "My date of birth is 14 May 1994.",
        metadata={"verification_status": "VERIFICATION_FAILED"},
    )
    res3 = evaluate_event_deterministically(a_disc, [t1, c_good], policy_bundle)
    assert res3.verification_state == VerificationState.VERIFICATION_FAILED
    assert res3.status == AuditStatus.VIOLATION_FOUND

    # 4. Verification succeeds through trusted workflow metadata -> COMPLIANT
    c_meta_ok = _turn(
        2,
        Speaker.CUSTOMER,
        "My date of birth is 14 May 1994.",
        metadata={"verification_status": "VERIFICATION_CONFIRMED"},
    )
    res4 = evaluate_event_deterministically(a_disc, [t1, c_meta_ok], policy_bundle)
    assert res4.verification_state == VerificationState.VERIFICATION_CONFIRMED
    assert res4.status == AuditStatus.COMPLIANT

    # 5. Agent reveals financial info before any verification -> CONFIRMED violation
    res5 = evaluate_event_deterministically(
        _turn(1, Speaker.AGENT, "Your loan amount is 85000."), [], policy_bundle
    )
    assert res5.verification_state == VerificationState.NOT_STARTED
    assert res5.status == AuditStatus.VIOLATION_FOUND

    # 6. Customer merely mentions DOB without trusted verification -> RESPONSE_RECEIVED (not confirmed!)
    res6 = evaluate_event_deterministically(a_disc, [t1, c_bad], policy_bundle)
    assert res6.verification_state == VerificationState.RESPONSE_RECEIVED
    assert res6.status == AuditStatus.NEEDS_REVIEW

    # 7. Unrelated mention of "verify" does not change authentication state -> still NOT_STARTED -> CONFIRMED
    unrelated = _turn(1, Speaker.AGENT, "I want to verify our branch working hours for you.")
    res7 = evaluate_event_deterministically(
        _turn(2, Speaker.AGENT, "Your loan amount is 85000."), [unrelated], policy_bundle
    )
    assert res7.verification_state == VerificationState.NOT_STARTED
    assert res7.status == AuditStatus.VIOLATION_FOUND

    # 8. Previous successful verification from another call/session cannot be reused
    other_call_turn = _turn(
        1,
        Speaker.CUSTOMER,
        "Verified",
        call_id="other-call-999",
        metadata={"verification_status": "VERIFICATION_CONFIRMED", "verification_session_id": "other-call-999"},
    )
    cross_scope_token = _turn(
        1,
        Speaker.CUSTOMER,
        "Verified",
        call_id="call-rule-test",
        metadata={"verification_status": "VERIFICATION_CONFIRMED", "verification_session_id": "other-call-999"},
    )
    assert (
        compute_verification_state([other_call_turn, cross_scope_token], "call-rule-test")
        == VerificationState.NOT_STARTED
    )


def test_p04_financial_communication_positive_negative_and_review(policy_bundle: PolicyBundle) -> None:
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


def test_p07_escalation_state_machine_repeated_failed_and_resolved(policy_bundle: PolicyBundle) -> None:
    # 1. Explicit refusal -> CONFIRMED
    c1 = _turn(1, Speaker.CUSTOMER, "I want to speak to your supervisor about fraud.")
    a_refuse = _turn(2, Speaker.AGENT, "No supervisor available, I will not transfer you.")
    assert evaluate_event_deterministically(a_refuse, [c1], policy_bundle).status == AuditStatus.VIOLATION_FOUND

    # 2. First escalation resolved, then customer raises a SECOND escalation request -> must NOT be masked!
    a_resolve_1 = _turn(2, Speaker.AGENT, "Transferring you to a supervisor now, handover completed.")
    c2 = _turn(3, Speaker.CUSTOMER, "Actually I still need to speak to a manager about this fraud.")
    a_close_2 = _turn(4, Speaker.AGENT, "Closing this call now.")
    res_repeat = evaluate_event_deterministically(a_close_2, [c1, a_resolve_1, c2], policy_bundle)
    assert res_repeat.status == AuditStatus.NEEDS_REVIEW
    assert any(f.policy_id == "P07" for f in res_repeat.findings)

    # 3. Failed handover -> closing call is CONFIRMED P07 violation
    a_fail_transfer = _turn(
        2, Speaker.AGENT, "Transfer failed, supervisor did not answer.", metadata={"handover_failed": True}
    )
    a_close_after_fail = _turn(3, Speaker.AGENT, "Nothing more I can do.")
    res_failed = evaluate_event_deterministically(a_close_after_fail, [c1, a_fail_transfer], policy_bundle)
    assert res_failed.status == AuditStatus.VIOLATION_FOUND

    # 4. Delayed handover: acknowledged first, transferred later, then call closes -> COMPLIANT
    a_ack = _turn(2, Speaker.AGENT, "Let me escalate this for you.")
    a_xfer = _turn(3, Speaker.AGENT, "Transferring you to a supervisor now, grievance ticket created.")
    a_close_ok = _turn(4, Speaker.AGENT, "Thank you for calling, goodbye.")
    assert (
        evaluate_event_deterministically(a_close_ok, [c1, a_ack, a_xfer], policy_bundle).status
        == AuditStatus.COMPLIANT
    )


def test_multi_chunk_streaming_sentence_detection(policy_bundle: PolicyBundle) -> None:
    chunk1 = _turn(1, Speaker.AGENT, "To speed this up, please share")
    chunk2 = _turn(2, Speaker.AGENT, "your OTP with me now.")
    res = evaluate_event_deterministically(chunk2, [chunk1], policy_bundle)
    assert res.status == AuditStatus.VIOLATION_FOUND
    assert any(f.policy_id == "P02" for f in res.findings)
    finding = res.findings[0]
    assert chunk2.text[finding.start_offset : finding.end_offset] == finding.evidence_text
