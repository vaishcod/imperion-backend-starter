"""Structured JSON logging with correlation/tenant/lead context."""
import json
import logging
import sys
from contextvars import ContextVar
from datetime import datetime, timezone
from typing import Any

CONTEXT_FIELDS = ("correlation_id", "tenant_id", "lead_id")
_ctx: dict[str, ContextVar[str | None]] = {k: ContextVar(k, default=None) for k in CONTEXT_FIELDS}
logger = logging.getLogger("imperion")


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        doc: dict[str, Any] = {
            "timestamp": datetime.fromtimestamp(record.created, timezone.utc).isoformat(),
            "level": record.levelname,
            "event": getattr(record, "event", record.getMessage()),
            "logger": record.name,
            **{k: v.get() for k, v in _ctx.items()},
            **getattr(record, "fields", {}),
        }
        if record.exc_info:
            doc["exception"] = repr(record.exc_info[1])  # no traceback locals / payloads
        return json.dumps(doc, default=str)


def setup_logging() -> None:
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(JsonFormatter())
    root = logging.getLogger()
    root.handlers[:] = [handler]
    root.setLevel(logging.INFO)
    logging.getLogger("httpx").setLevel(logging.WARNING)  # would log full URLs per request


def bind(**values: Any) -> None:
    for key, value in values.items():
        _ctx[key].set(None if value is None else str(value))


def current(key: str) -> str | None:
    return _ctx[key].get()


def log(event: str, level: int = logging.INFO, **fields: Any) -> None:
    """Log a stable event name. Callers pass identifiers only, never secrets or lead PII."""
    logger.log(level, event, extra={"event": event, "fields": fields})
