"""Centralized logging configuration for the lifecycle pipeline.

Every entry point (Airflow tasks, ESP sender, CLI runs) calls
:func:`configure_logging` once at process start, then uses
``logging.getLogger(__name__)`` everywhere else.

Format selection is driven by the ``LIFECYCLE_LOG_FORMAT`` environment
variable: ``"console"`` for human-friendly text in development, anything
else (the default) for one-line JSON in production.

Run-scoped context (campaign_id, run_date, task_id) is enriched onto every
log record via :class:`ContextFilter`, populated through :class:`LogContext`
or the :func:`log_context` context manager.
"""

from __future__ import annotations

import json
import logging
import logging.config
import os
import threading
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import yaml

_LOG = logging.getLogger(__name__)
_DEFAULT_CONFIG_PATH = Path(__file__).resolve().parents[2] / "config" / "logging.yaml"

_RECORD_RESERVED = frozenset({
    "args", "asctime", "created", "exc_info", "exc_text", "filename",
    "funcName", "levelname", "levelno", "lineno", "message", "module",
    "msecs", "msg", "name", "pathname", "process", "processName",
    "relativeCreated", "stack_info", "thread", "threadName", "taskName",
})


class LogContext:
    """Thread-local key/value bag merged onto every emitted log record.

    Use :meth:`set` at the start of a task to attach run metadata, and
    :meth:`clear` (or the :func:`log_context` context manager) to reset it.
    """

    _local = threading.local()

    @classmethod
    def get(cls) -> dict[str, Any]:
        """Return a shallow copy of the current thread's context.

        Returns:
            Mapping of context keys to values. Empty when nothing is set.
        """
        return getattr(cls._local, "context", {}).copy()

    @classmethod
    def set(cls, **kwargs: Any) -> None:
        """Merge ``kwargs`` into the current thread's context.

        Args:
            **kwargs: Fields to attach to subsequent log records.
        """
        existing = getattr(cls._local, "context", {})
        cls._local.context = {**existing, **kwargs}

    @classmethod
    def clear(cls) -> None:
        """Drop all fields from the current thread's context."""
        cls._local.context = {}


@contextmanager
def log_context(**kwargs: Any) -> Iterator[None]:
    """Temporarily push fields onto :class:`LogContext` for a block.

    Args:
        **kwargs: Fields to attach to log records emitted inside the block.

    Yields:
        None.

    Example:
        >>> with log_context(campaign_id="x", run_date="2026-05-06"):
        ...     do_work()
    """
    previous = LogContext.get()
    LogContext.set(**kwargs)
    try:
        yield
    finally:
        LogContext._local.context = previous


class ContextFilter(logging.Filter):
    """Logging filter that copies :class:`LogContext` fields onto each record."""

    def filter(self, record: logging.LogRecord) -> bool:
        """Attach context fields to ``record`` if not already present.

        Args:
            record: The log record being processed.

        Returns:
            Always ``True`` — this filter only enriches, never drops.
        """
        for key, value in LogContext.get().items():
            if not hasattr(record, key):
                setattr(record, key, value)
        return True


class JsonFormatter(logging.Formatter):
    """Formatter that emits one JSON object per log record.

    The output is stable enough for downstream log routers (Cloud Logging,
    Datadog) to parse without an additional grok step.
    """

    def format(self, record: logging.LogRecord) -> str:
        """Render ``record`` as a single-line JSON string.

        Args:
            record: The log record to format.

        Returns:
            A JSON string with the standard fields plus any extras attached
            via :class:`LogContext` or ``logger.info(..., extra={...})``.
        """
        payload: dict[str, Any] = {
            "timestamp": self.formatTime(record, datefmt="%Y-%m-%dT%H:%M:%S%z"),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }

        for key, value in record.__dict__.items():
            if key not in _RECORD_RESERVED and not key.startswith("_"):
                payload[key] = value

        if record.exc_info:
            payload["exception"] = self.formatException(record.exc_info)

        return json.dumps(payload, default=str, ensure_ascii=False)


def configure_logging(
    config_path: str | os.PathLike[str] | None = None,
    *,
    level: str | None = None,
) -> None:
    """Apply the dictConfig defined in ``config/logging.yaml``.

    Idempotent — safe to invoke multiple times in the same process.

    Args:
        config_path: Optional override for the YAML config file. Falls back
            to the ``LIFECYCLE_LOG_CONFIG`` environment variable, then to
            the bundled ``config/logging.yaml``.
        level: Optional override for the ``lifecycle`` logger level.
            Falls back to the ``LIFECYCLE_LOG_LEVEL`` environment variable.

    Raises:
        FileNotFoundError: If the resolved config path does not exist.
        yaml.YAMLError: If the config file is malformed.
    """
    path = Path(
        config_path
        or os.environ.get("LIFECYCLE_LOG_CONFIG")
        or _DEFAULT_CONFIG_PATH
    )
    with path.open("r", encoding="utf-8") as fh:
        config = yaml.safe_load(fh)

    if os.environ.get("LIFECYCLE_LOG_FORMAT") == "console":
        for handler in config.get("handlers", {}).values():
            handler["formatter"] = "console"

    logging.config.dictConfig(config)

    effective_level = level or os.environ.get("LIFECYCLE_LOG_LEVEL")
    if effective_level:
        logging.getLogger("lifecycle").setLevel(effective_level.upper())

    _LOG.debug("logging configured", extra={"config_path": str(path)})
