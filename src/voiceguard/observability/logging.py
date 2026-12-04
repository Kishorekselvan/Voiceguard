"""Structured JSON logging with automatic transcript and PII redaction."""

import json
import logging
import re
from datetime import UTC, datetime
from typing import Any

_CARD_RE = re.compile(r"\b(?:\d[ -]?){13,16}\b")
_PAN_RE = re.compile(r"\b[A-Z]{5}[0-9]{4}[A-Z]\b")
_AADHAAR_RE = re.compile(r"\b\d{4}[ -]?\d{4}[ -]?\d{4}\b")
_OTP_RE = re.compile(r"(?i)\b(otp|pin|cvv|password|passcode)\s*(?:is|:|=)?\s*\d{3,8}\b")

SENSITIVE_KEYS = frozenset(
    {
        "text",
        "transcript",
        "evidence_text",
        "raw_text",
        "password",
        "otp",
        "cvv",
        "authorization",
        "x-api-key",
        "api_key",
        "token",
        "secret",
    }
)


def redact_sensitive_text(value: str) -> str:
    """Mask card numbers, PAN, Aadhaar, and inline credential numbers before logging."""
    masked = _CARD_RE.sub("[REDACTED_CARD]", value)
    masked = _PAN_RE.sub("[REDACTED_PAN]", masked)
    masked = _AADHAAR_RE.sub("[REDACTED_ID]", masked)
    masked = _OTP_RE.sub(r"\1=[REDACTED]", masked)
    return masked


def sanitize_log_payload(payload: dict[str, Any]) -> dict[str, Any]:
    """Return a copy of structured log extras with sensitive transcript text redacted."""
    clean: dict[str, Any] = {}
    for key, val in payload.items():
        if key.lower() in SENSITIVE_KEYS:
            clean[key] = "[REDACTED_TRANSCRIPT]"
        elif isinstance(val, str):
            clean[key] = redact_sensitive_text(val)
        elif isinstance(val, dict):
            clean[key] = sanitize_log_payload(val)
        else:
            clean[key] = val
    return clean


class JsonFormatter(logging.Formatter):
    """Emit single-line JSON log records with safe redaction."""

    def format(self, record: logging.LogRecord) -> str:
        log_obj: dict[str, Any] = {
            "timestamp": datetime.now(UTC).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "message": redact_sensitive_text(record.getMessage()),
        }
        extra = getattr(record, "extra_data", None)
        if isinstance(extra, dict):
            log_obj["context"] = sanitize_log_payload(extra)
        if record.exc_info:
            log_obj["exception"] = self.formatException(record.exc_info)
        return json.dumps(log_obj, default=str)


def configure_logging(level: str = "INFO") -> None:
    """Configure root logger for structured JSON output."""
    root = logging.getLogger()
    root.setLevel(level.upper())
    handler = logging.StreamHandler()
    handler.setFormatter(JsonFormatter())
    root.handlers.clear()
    root.addHandler(handler)


def get_logger(name: str) -> logging.Logger:
    """Return a module logger."""
    return logging.getLogger(name)
