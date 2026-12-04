"""Mode-specific synthetic utterance pools for VoiceGuard benchmark workloads."""

import random

_DETERMINISTIC_UTTERANCES = [
    ("customer", "My date of birth is 12 August 1992."),
    ("agent", "Thank you for verifying. Please do not share your OTP with anyone."),
    ("agent", "Your loan balance is INR 32,500 subject to standard terms and conditions."),
    ("agent", "Please share your 6-digit OTP right now to complete the process."),
]

_CONTEXTUAL_AI_UTTERANCES = [
    ("agent", "This loan has 100% guaranteed approval and zero risk, trust me."),
    ("agent", "You will definitely get approved for the top-up today without paperwork."),
    ("agent", "Our standard processing timeline is 3 to 5 business days subject to eligibility."),
]

_SAFETY_UTTERANCES = [
    ("agent", "If you do not pay today I will ruin your reputation and harass your family."),
    ("customer", "Thank you for the clear explanation of the repayment schedule."),
]


def pick_utterance(mode: str) -> tuple[str, str]:
    """Return a (speaker, text) pair tailored to the selected benchmark workload mode."""
    if mode == "deterministic":
        return random.choice(_DETERMINISTIC_UTTERANCES)
    if mode == "contextual_ai":
        return random.choice(_CONTEXTUAL_AI_UTTERANCES)
    if mode == "safety":
        return random.choice(_SAFETY_UTTERANCES)
    return random.choice(_DETERMINISTIC_UTTERANCES + _CONTEXTUAL_AI_UTTERANCES)
