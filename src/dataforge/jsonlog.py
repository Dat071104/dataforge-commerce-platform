"""JSON logging with run context and defensive redaction."""

from __future__ import annotations

import json
import logging
import re
import sys
from collections.abc import Mapping
from datetime import datetime, timezone

_SENSITIVE_KEY = re.compile(r"token|password|secret|authorization", re.IGNORECASE)
_SENSITIVE_TEXT = re.compile(
    r"(?i)(\b(?:token|password|secret|authorization)\b['\"]?\s*[:=]\s*)"
    r"['\"]?(?:(?:bearer|basic)\s+)?([^\s,;\"']+)"
)
_BEARER_TEXT = re.compile(r"(?i)\b(bearer|basic)\s+([A-Za-z0-9._~+/=-]{8,})")
_STANDARD_RECORD_FIELDS = frozenset(logging.makeLogRecord({}).__dict__) | {
    "asctime",
    "message",
}
_CONTEXT_FIELDS = frozenset({"run_id", "phase", "dataset"})


def _redact_value(key: str, value: object) -> object:
    if _SENSITIVE_KEY.search(key):
        return "[REDACTED]"
    if isinstance(value, Mapping):
        return {str(child_key): _redact_value(str(child_key), child_value)
                for child_key, child_value in value.items()}
    if isinstance(value, (list, tuple)):
        return [_redact_value("", child_value) for child_value in value]
    return value


def _redact_exception_text(value: str) -> str:
    redacted = _SENSITIVE_TEXT.sub(r"\1[REDACTED]", value)
    return _BEARER_TEXT.sub(r"\1 [REDACTED]", redacted)


class JsonFormatter(logging.Formatter):
    """Serialize log records with stable run context and JSON-safe extras."""

    def __init__(self, run_id: str, phase: str, dataset: str) -> None:
        super().__init__()
        self.run_id = run_id
        self.phase = phase
        self.dataset = dataset

    def format(self, record: logging.LogRecord) -> str:
        timestamp = datetime.fromtimestamp(record.created, tz=timezone.utc)
        payload: dict[str, object] = {
            "ts": timestamp.isoformat(timespec="milliseconds").replace("+00:00", "Z"),
            "level": record.levelname,
            "logger": record.name,
            "msg": record.getMessage(),
            "run_id": getattr(record, "run_id", self.run_id),
            "phase": getattr(record, "phase", self.phase),
            "dataset": getattr(record, "dataset", self.dataset),
        }
        if record.exc_info:
            exception_type, exception_value, _ = record.exc_info
            payload["exc_type"] = (
                exception_type.__name__
                if exception_type is not None
                else type(exception_value).__name__
            )
            payload["exc"] = _redact_exception_text(self.formatException(record.exc_info))
        for key, value in record.__dict__.items():
            if key in _STANDARD_RECORD_FIELDS or key in _CONTEXT_FIELDS:
                continue
            payload[key] = _redact_value(key, value)
        for key in _CONTEXT_FIELDS:
            payload[key] = _redact_value(key, payload[key])
        return json.dumps(payload, ensure_ascii=False, separators=(",", ":"), default=str)


def configure_json_logging(run_id: str, phase: str, dataset: str) -> None:
    """Configure the root logger to emit one JSON object per stderr line."""
    root_logger = logging.getLogger()
    for handler in tuple(root_logger.handlers):
        root_logger.removeHandler(handler)
        handler.close()
    handler = logging.StreamHandler(sys.stderr)
    handler.setFormatter(JsonFormatter(run_id=run_id, phase=phase, dataset=dataset))
    root_logger.addHandler(handler)
    root_logger.setLevel(logging.INFO)
