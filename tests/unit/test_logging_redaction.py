"""Unit tests for transcript and PII redaction in structured logs."""

import json
import logging

from voiceguard.observability.logging import JsonFormatter, redact_sensitive_text, sanitize_log_payload


def test_redact_sensitive_text_masks_cards_pan_and_otp() -> None:
    raw = "Card 4532 1100 8821 9044, PAN ABCDE1234F, OTP is 492817"
    redacted = redact_sensitive_text(raw)
    assert "4532" not in redacted
    assert "ABCDE1234F" not in redacted
    assert "492817" not in redacted
    assert "[REDACTED_CARD]" in redacted
    assert "[REDACTED_PAN]" in redacted


def test_json_formatter_redacts_transcript_fields() -> None:
    formatter = JsonFormatter()
    record = logging.LogRecord(
        name="voiceguard.test",
        level=logging.INFO,
        pathname=__file__,
        lineno=1,
        msg="Ingested event",
        args=(),
        exc_info=None,
    )
    record.extra_data = {"event_id": "e1", "text": "Please tell me your OTP 123456"}
    formatted = json.loads(formatter.format(record))
    assert formatted["context"]["text"] == "[REDACTED_TRANSCRIPT]"
    assert sanitize_log_payload({"transcript": "secret"})["transcript"] == "[REDACTED_TRANSCRIPT]"
    assert sanitize_log_payload({"authorization": "Bearer abc", "x-api-key": "k"}) == {
        "authorization": "[REDACTED_TRANSCRIPT]",
        "x-api-key": "[REDACTED_TRANSCRIPT]",
    }
