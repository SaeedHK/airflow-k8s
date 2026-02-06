"""Structured JSON logger for the airflow_k8s package.

Outputs logs in JSON format for easy parsing by Promtail/Loki.
Supports context binding for fields like run_id, aoi_id, date.

Usage:
    from airflow_k8s.logger import logger, LogContext

    # Simple logging (backward compatible)
    logger.info("Processing started")

    # Pass extra fields directly to log calls
    logger.info("Processing AOI", extra={"aoi_id": "aoi_1", "run_id": "abc123"})

    # With context - fields become searchable in Grafana
    with LogContext(run_id="abc123", aoi_id="aoi_1", date="2024-01-15"):
        logger.info("Processing AOI")  # Includes run_id, aoi_id, date in JSON

    # Combine context with extra (extra overrides context)
    with LogContext(run_id="abc123"):
        logger.info("Processing", extra={"aoi_id": "aoi_1"})  # Has both run_id and aoi_id
"""

import contextvars
import json
import logging
import sys
from contextlib import contextmanager
from datetime import UTC, date, datetime
from typing import Any

# Context variable to store current logging context
_log_context: contextvars.ContextVar[dict[str, Any]] = contextvars.ContextVar(
    "log_context",
    default={},  # noqa: B039
)


class JSONFormatter(logging.Formatter):
    """Formats log records as JSON with context fields."""

    # Standard LogRecord attributes to exclude from extra fields
    _RESERVED_ATTRS = frozenset(
        {
            "name",
            "msg",
            "args",
            "created",
            "filename",
            "funcName",
            "levelname",
            "levelno",
            "lineno",
            "module",
            "msecs",
            "pathname",
            "process",
            "processName",
            "relativeCreated",
            "stack_info",
            "exc_info",
            "exc_text",
            "thread",
            "threadName",
            "taskName",
            "message",
        }
    )

    def format(self, record: logging.LogRecord) -> str:
        # Base log entry
        log_entry = {
            "timestamp": datetime.now(UTC).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }

        # Add context fields (from LogContext)
        context = _log_context.get()
        if context:
            log_entry.update(context)

        # Add extra fields passed to log call (these override context)
        for key, value in record.__dict__.items():
            if key not in self._RESERVED_ATTRS and not key.startswith("_"):
                if isinstance(value, date | datetime):
                    log_entry[key] = value.isoformat()
                else:
                    log_entry[key] = value

        # Add exception info if present
        if record.exc_info:
            log_entry["exception"] = self.formatException(record.exc_info)

        return json.dumps(log_entry, default=str)


class LogContext:
    """Context manager for adding structured fields to logs.

    Args:
        **fields: Key-value pairs to include in all logs within this context.
            Common fields: run_id, aoi_id, date, dag_id, task_id

    Example:
        with LogContext(run_id="abc", aoi_id="aoi_1"):
            logger.info("Processing")  # JSON includes run_id and aoi_id
    """

    def __init__(self, **fields: Any):
        self.fields = self._serialize_fields(fields)
        self._token: contextvars.Token | None = None

    def _serialize_fields(self, fields: dict[str, Any]) -> dict[str, Any]:
        """Convert non-serializable types to strings."""
        result = {}
        for key, value in fields.items():
            if isinstance(value, date | datetime):
                result[key] = value.isoformat()
            else:
                result[key] = value
        return result

    def __enter__(self) -> "LogContext":
        self.bind()
        return self

    def __exit__(self, *_args: Any) -> None:
        self.unbind()

    def bind(self) -> None:
        """Bind context fields to current context."""
        current = _log_context.get().copy()
        current.update(self.fields)
        self._token = _log_context.set(current)

    def unbind(self) -> None:
        """Remove bound context fields."""
        if self._token is not None:
            _log_context.reset(self._token)
            self._token = None


@contextmanager
def log_context(**fields: Any):
    """Functional context manager for log context.

    Example:
        with log_context(run_id="abc", aoi_id="aoi_1"):
            logger.info("Processing")
    """
    ctx = LogContext(**fields)
    ctx.bind()
    try:
        yield ctx
    finally:
        ctx.unbind()


def get_logger(name: str = "airflow_k8s") -> logging.Logger:
    """Get a logger configured for JSON output."""
    log = logging.getLogger(name)

    if not log.handlers:
        handler = logging.StreamHandler(sys.stdout)
        handler.setFormatter(JSONFormatter())
        log.addHandler(handler)
        log.setLevel(logging.INFO)
        log.propagate = False

    return log


# Default logger instance
logger = get_logger("airflow_k8s")
