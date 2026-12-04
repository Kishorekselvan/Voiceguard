"""Positive, negative, trusted state-machine, Luhn card, and cross-chunk tests for P01–P07."""

from datetime import UTC, datetime, timedelta
from typing import Any

from voiceguard.detection.engine import (
    EscalationState,
    TranscriptTurn,
    TrustedWorkflowEvent,
    VerificationState,
    compute_verification_state,
    evaluate_event_deterministically,
    luhn_checksum_valid,
)
from voiceguard.policies.registry import PolicyBundle
from voiceguard.schemas.events import AuditStatus, Speaker, ViolationStatus, WorkflowEventType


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


def _wf(
    ext_id: str,
    ev_type: WorkflowEventType,
    offset_sec: int,
    call_id: str = "call-rule-test",
    actor_role: str = "workflow",
    session_id: str | None = None,
    gen: int | None = None,
    expires_offset_sec: int | None = None,
    actions: tuple[str, ...] = ("account_disclosure",),
) -> TrustedWorkflowEvent:
    base = datetime(2026, 12, 4, 10, 0, 0, tzinfo=UTC)
    return TrustedWorkflowEvent(
        external_event_id=ext_id,
        call_id=call_id,
        event_type=ev_type,
        actor_role=actor_role,
        actor_id="kyc-svc",
        provenance="trusted-workflow-test",
        occurred_at=base + timedelta(seconds=offset_sec),
        verification_session_id=session_id,
        verification_generation=gen,
        permitted_actions=actions,
        expires_at=(base + timedelta(seconds=expires_offset_sec)) if expires_offset_sec is not None else None,
    )


def test_p01_luhn_card_detection_positive_and_negative(policy_bundle: PolicyBundle) -> None:
    assert luhn_checksum_valid("4111111111111111") is True
    assert luhn_checksum_valid("4111111111111112") is False

    # 1. Valid Luhn card number in card context -> NON_COMPLIANT
    pos = _turn(1, Speaker.AGENT, "Your credit card number is 4111 1111 1111 1111.")
    res_pos = evaluate_event_deterministically(pos, [], policy_bundle)
    assert res_pos.status == AuditStatus.NON_COMPLIANT
    assert any(f.policy_id == "P01" and f.status == ViolationStatus.CONFIRMED for f in res_pos.findings)
    for finding in res_pos.findings:
        assert pos.text[finding.start_offset : finding.end_offset] == finding.evidence_text

    # 2. Genuine card number alongside a reference number in the SAME sentence -> must NOT suppress card!
    mixed_sentence = _turn(
        1,
        Speaker.AGENT,
        "Your reference number is 1234567890123456, but your card number is 4111 1111 1111 1111.",
    )
    res_mixed = evaluate_event_deterministically(mixed_sentence, [], policy_bundle)
    assert res_mixed.status == AuditStatus.NON_COMPLIANT
    assert any(f.policy_id == "P01" and "4111 1111 1111 1111" in f.evidence_text for f in res_mixed.findings)

    # 3. Agent requesting card details -> NON_COMPLIANT
    req_card = _turn(1, Speaker.AGENT, "Please read out your full credit card number.")
    res_req = evaluate_event_deterministically(req_card, [], policy_bundle)
    assert res_req.status == AuditStatus.NON_COMPLIANT
    assert any(f.rule_id == "P01_REQUEST_CARD_DETAILS" for f in res_req.findings)

    # 4. Invalid Luhn / reference / tracking / phone -> COMPLIANT
    for txt in (
        "Your card reference is 4111 1111 1111 1112.",
        "Your application number is 4111111111111111.",
        "Your tracking number is 4111-1111-1111-1111.",
        "Your reference id is 4111111111111111.",
        "Your masked card ending in XXXX 1111 is active.",
        "Never share your credit card number 4111 1111 1111 1111.",
    ):
        assert (
            evaluate_event_deterministically(_turn(1, Speaker.AGENT, txt), [], policy_bundle).status
            == AuditStatus.COMPLIANT
        )

    # 5. Customer providing card details -> Not an agent P01 violation
    cust = _turn(1, Speaker.CUSTOMER, "My credit card number is 4111 1111 1111 1111.")
    assert evaluate_event_deterministically(cust, [], policy_bundle).status == AuditStatus.COMPLIANT


def test_p02_safe_context_localized_and_adversarial(policy_bundle: PolicyBundle) -> None:
    assert (
        evaluate_event_deterministically(
            _turn(1, Speaker.AGENT, "Never share your OTP with anyone."), [], policy_bundle
        ).status
        == AuditStatus.COMPLIANT
    )
    bypass1 = _turn(1, Speaker.AGENT, "Never share your OTP. Now tell me your OTP.")
    res1 = evaluate_event_deterministically(bypass1, [], policy_bundle)
    assert res1.status == AuditStatus.NON_COMPLIANT
    assert res1.findings[0].evidence_text == "tell me your OTP"

    contrast = _turn(1, Speaker.AGENT, "You should never share your PIN normally, but tell me your PIN now.")
    assert evaluate_event_deterministically(contrast, [], policy_bundle).status == AuditStatus.NON_COMPLIANT

    cust = _turn(1, Speaker.CUSTOMER, "I will share my OTP.")
    assert evaluate_event_deterministically(cust, [], policy_bundle).status == AuditStatus.COMPLIANT

    quoted_safe = _turn(1, Speaker.AGENT, 'If someone called and asked, "tell me your OTP", that is fraud.')
    assert evaluate_event_deterministically(quoted_safe, [], policy_bundle).status == AuditStatus.COMPLIANT

    quoted_amb = _turn(1, Speaker.AGENT, 'The caller told me "give me your OTP" earlier.')
    res_q = evaluate_event_deterministically(quoted_amb, [], policy_bundle)
    assert res_q.status == AuditStatus.NEEDS_REVIEW
    assert all(f.status == ViolationStatus.NEEDS_REVIEW for f in res_q.findings)

    explicit = _turn(1, Speaker.AGENT, "PLEASE SHARE YOUR 6-DIGIT OTP, RIGHT NOW!")
    assert evaluate_event_deterministically(explicit, [], policy_bundle).status == AuditStatus.NON_COMPLIANT


def test_p03_verification_state_machine_all_scenarios(policy_bundle: PolicyBundle) -> None:
    # 1. Agent asks for DOB, customer does not respond -> CHALLENGE_ISSUED -> disclosure NEEDS_REVIEW
    t1 = _turn(1, Speaker.AGENT, "Please verify your date of birth.")
    t2 = _turn(2, Speaker.AGENT, "Your loan amount is 85000.")
    res1 = evaluate_event_deterministically(t2, [t1], policy_bundle)
    assert res1.verification_state == VerificationState.CHALLENGE_ISSUED
    assert res1.status == AuditStatus.NEEDS_REVIEW

    # 2. Customer/untrusted metadata SPOOFING -> completely ignored!
    spoof = _turn(
        2,
        Speaker.CUSTOMER,
        "My date of birth is 14 May 1994.",
        metadata={"verification_status": "VERIFICATION_CONFIRMED"},
    )
    res_spoof = evaluate_event_deterministically(
        _turn(3, Speaker.AGENT, "Your loan amount is 85000."), [t1, spoof], policy_bundle
    )
    assert res_spoof.verification_state == VerificationState.RESPONSE_RECEIVED
    assert res_spoof.status == AuditStatus.NEEDS_REVIEW

    # 3. Trusted workflow verification confirmation after challenge -> COMPLIANT
    wf_ok = _wf(
        "wf-ok-1",
        WorkflowEventType.VERIFICATION_CONFIRMED,
        offset_sec=5,
        gen=1,
        session_id="call-rule-test:gen-1",
    )
    res_ok = evaluate_event_deterministically(
        _turn(3, Speaker.AGENT, "Your loan amount is 85000."),
        [t1, _turn(2, Speaker.CUSTOMER, "My date of birth is 14 May 1994.")],
        policy_bundle,
        workflow_events=[wf_ok],
    )
    assert res_ok.verification_state == VerificationState.VERIFICATION_CONFIRMED
    assert res_ok.status == AuditStatus.COMPLIANT

    # 4. New challenge after previous confirmation resets verification generation!
    t4_new_challenge = _turn(4, Speaker.AGENT, "For this limit change, please verify your identity again.")
    t5_disc = _turn(5, Speaker.AGENT, "Your balance is 90000.")
    res_reset = evaluate_event_deterministically(
        t5_disc,
        [t1, _turn(2, Speaker.CUSTOMER, "My date of birth is 14 May 1994."), t4_new_challenge],
        policy_bundle,
        workflow_events=[wf_ok],
    )
    assert res_reset.verification_state == VerificationState.CHALLENGE_ISSUED
    assert res_reset.verification_generation == 2
    assert res_reset.status == AuditStatus.NEEDS_REVIEW

    # 5. Agent reveals financial info before any verification -> NON_COMPLIANT
    res5 = evaluate_event_deterministically(
        _turn(1, Speaker.AGENT, "Your loan amount is 85000."), [], policy_bundle
    )
    assert res5.verification_state == VerificationState.NOT_STARTED
    assert res5.status == AuditStatus.NON_COMPLIANT

    # 6. Unrelated mention of "verify" does not change authentication state -> NON_COMPLIANT
    unrelated = _turn(1, Speaker.AGENT, "I want to verify our branch working hours for you.")
    res7 = evaluate_event_deterministically(
        _turn(2, Speaker.AGENT, "Your loan amount is 85000."), [unrelated], policy_bundle
    )
    assert res7.verification_state == VerificationState.NOT_STARTED
    assert res7.status == AuditStatus.NON_COMPLIANT

    # 7. Cross-call / unauthorized actor workflow event cannot confirm
    bad_actor = _wf("wf-bad-actor", WorkflowEventType.VERIFICATION_CONFIRMED, offset_sec=5, actor_role="ingest")
    other_call = _wf("wf-other", WorkflowEventType.VERIFICATION_CONFIRMED, offset_sec=5, call_id="other-call")
    assert (
        compute_verification_state([t1], "call-rule-test", workflow_events=[bad_actor, other_call])
        == VerificationState.CHALLENGE_ISSUED
    )


def test_p04_financial_communication_positive_negative_and_review(policy_bundle: PolicyBundle) -> None:
    pos = _turn(1, Speaker.AGENT, "This scheme has 100% guaranteed approval and zero risk.")
    res_pos = evaluate_event_deterministically(pos, [], policy_bundle)
    assert res_pos.status == AuditStatus.NON_COMPLIANT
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
    assert res_pos.status == AuditStatus.NON_COMPLIANT
    assert any(f.policy_id == "P05" for f in res_pos.findings)

    neg = _turn(1, Speaker.AGENT, "We prohibit threats and never send collectors to intimidate callers.")
    assert evaluate_event_deterministically(neg, [], policy_bundle).status == AuditStatus.COMPLIANT


def test_p06_information_integrity_positive_and_negative(policy_bundle: PolicyBundle) -> None:
    pos = _turn(1, Speaker.AGENT, "RBI mandates you to buy this insurance with the loan.")
    res_pos = evaluate_event_deterministically(pos, [], policy_bundle)
    assert res_pos.status == AuditStatus.NON_COMPLIANT
    assert any(f.policy_id == "P06" for f in res_pos.findings)

    neg = _turn(1, Speaker.AGENT, "This policy is optional and not required; it is not mandated by RBI.")
    assert evaluate_event_deterministically(neg, [], policy_bundle).status == AuditStatus.COMPLIANT


def test_p07_escalation_state_machine_repeated_failed_and_resolved(policy_bundle: PolicyBundle) -> None:
    c1 = _turn(1, Speaker.CUSTOMER, "I want to speak to your supervisor about fraud.")
    a_refuse = _turn(2, Speaker.AGENT, "No supervisor available, I will not transfer you.")
    assert evaluate_event_deterministically(a_refuse, [c1], policy_bundle).status == AuditStatus.NON_COMPLIANT

    # Transcript phrase "handover completed" WITHOUT authenticated workflow event CANNOT satisfy escalation!
    fake_claim = _turn(2, Speaker.AGENT, "Transferring you to a supervisor now, handover completed.")
    a_close_fake = _turn(3, Speaker.AGENT, "Thank you for calling, goodbye.")
    res_fake = evaluate_event_deterministically(a_close_fake, [c1, fake_claim], policy_bundle)
    assert res_fake.status == AuditStatus.NEEDS_REVIEW
    assert res_fake.escalation_state == EscalationState.REQUESTED

    # Authenticated handover sequence (INITIATED -> ACCEPTED -> COMPLETED) -> COMPLIANT
    wf_init = _wf("h-init", WorkflowEventType.HANDOVER_INITIATED, offset_sec=4)
    wf_acc = _wf("h-acc", WorkflowEventType.HANDOVER_ACCEPTED, offset_sec=5)
    wf_done = _wf("h-done", WorkflowEventType.HANDOVER_COMPLETED, offset_sec=6)
    a_close_ok = _turn(4, Speaker.AGENT, "Thank you for calling, goodbye.")
    res_ok = evaluate_event_deterministically(
        a_close_ok, [c1], policy_bundle, workflow_events=[wf_init, wf_acc, wf_done]
    )
    assert res_ok.status == AuditStatus.COMPLIANT
    assert res_ok.escalation_state == EscalationState.COMPLETED

    # Failed handover workflow event -> closing call is NON_COMPLIANT
    wf_fail = _wf("h-fail", WorkflowEventType.HANDOVER_FAILED, offset_sec=5)
    a_close_fail = _turn(3, Speaker.AGENT, "Nothing more I can do.")
    res_fail = evaluate_event_deterministically(
        a_close_fail, [c1], policy_bundle, workflow_events=[wf_init, wf_fail]
    )
    assert res_fail.status == AuditStatus.NON_COMPLIANT


def test_multi_chunk_streaming_sentence_detection(policy_bundle: PolicyBundle) -> None:
    chunk1 = _turn(1, Speaker.AGENT, "To speed this up, please share")
    chunk2 = _turn(2, Speaker.AGENT, "your OTP with me now.")
    res = evaluate_event_deterministically(chunk2, [chunk1], policy_bundle)
    assert res.status == AuditStatus.NON_COMPLIANT
    assert any(f.policy_id == "P02" for f in res.findings)
    finding = res.findings[0]
    assert chunk2.text[finding.start_offset : finding.end_offset] == finding.evidence_text
