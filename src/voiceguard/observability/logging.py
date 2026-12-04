"""Structured JSON logging with recursive container & traceback PII/secret redaction."""

import json
import logging
import re
from datetime import UTC, datetime
from typing import Any

_CARD_RE = re.compile(r"\b(?:\d[ -]?){13,16}\b")
_PAN_RE = re.compile(r"\b[A-Z]{5}[0-9]{4}[A-Z]\b")
_AADHAAR_RE = re.compile(r"\b\d{4}[ -]?\d{4}[ -]?\d{4}\b")
_OTP_RE = re.compile(r"(?i)\b(otp|pin|cvv|password|passcode)\s*(?:is|:|=)?\s*\d{3,8}\b")
_BEARER_RE = re.compile(r"(?i)\bBearer\s+[A-Za-z0-9._\-]{6,}")

SENSITIVE_KEYS = frozenset(
    {
        "text",
        "transcript",
        "evidence_text",
        "raw_text",
        "password",
        "otp",
        "cvv",
        "pin",
        "authorization",
        "x-api-key",
        "api_key",
        "token",
        "secret",
        "cookie",
        "set-cookie",
    }
)


def redact_sensitive_text(value: str) -> str:
    """Mask card numbers, PAN, Aadhaar, Bearer tokens, and inline credential numbers."""
    masked = _BEARER_RE.sub("Bearer [REDACTED_TOKEN]", value)
    masked = _CARD_RE.sub("[REDACTED_CARD]", masked)
    masked = _PAN_RE.sub("[REDACTED_PAN]", masked)
    masked = _AADHAAR_RE.sub("[REDACTED_ID]", masked)
    masked = _OTP_RE.sub(r"\1=[REDACTED]", masked)
    return masked


def _sanitize_value(val: Any) -> Any:
    if isinstance(val, dict):
        return sanitize_log_payload(val)
    if isinstance(val, list):
        return [_sanitize_value(item) for item in val]
    if isinstance(val, tuple):
        return tuple(_sanitize_value(item) for item in val)
    if isinstance(val, set):
        return [_sanitize_value(item) for item in val]
    if isinstance(val, str):
        return redact_sensitive_text(val)
    return val


def sanitize_log_payload(payload: dict[str, Any]) -> dict[str, Any]:
    """Recursively sanitize dicts, lists, tuples, and strings in structured log extras."""
    clean: dict[str, Any] = {}
    for key, val in payload.items():
        if str(key).lower() in SENSITIVE_KEYS:
            clean[key] = "[REDACTED_TRANSCRIPT]"
        else:
            clean[key] = _sanitize_value(val)
    return clean


class JsonFormatter(logging.Formatter):
    """Emit single-line JSON log records with safe redaction including tracebacks."""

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
            log_obj["exception"] = redact_sensitive_text(self.formatException(record.exc_info))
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
