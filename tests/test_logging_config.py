"""Unit tests for :mod:`lifecycle.logging_config`."""

from __future__ import annotations

import json
import logging
from io import StringIO

import pytest

from lifecycle.logging_config import (
    ContextFilter,
    JsonFormatter,
    LogContext,
    configure_logging,
    log_context,
)


@pytest.fixture(autouse=True)
def reset_log_context() -> None:
    """Ensure each test starts with an empty log context."""
    LogContext.clear()


def _capture(level: int = logging.INFO) -> tuple[logging.Logger, StringIO]:
    """Build an isolated logger that writes JSON to a StringIO buffer.

    Args:
        level: Minimum level for the logger.

    Returns:
        A tuple of the logger and the buffer it writes to.
    """
    buffer = StringIO()
    logger = logging.getLogger(f"lifecycle.test.{id(buffer)}")
    logger.handlers.clear()
    logger.setLevel(level)
    logger.propagate = False

    handler = logging.StreamHandler(buffer)
    handler.setFormatter(JsonFormatter())
    handler.addFilter(ContextFilter())
    logger.addHandler(handler)
    return logger, buffer


class TestLogContext:
    """Behavioral tests for :class:`LogContext`."""

    def test_set_then_get_round_trips(self) -> None:
        LogContext.set(campaign_id="camp", run_date="2026-05-06")
        context = LogContext.get()
        assert context == {"campaign_id": "camp", "run_date": "2026-05-06"}

    def test_clear_drops_all_fields(self) -> None:
        LogContext.set(x=1)
        LogContext.clear()
        assert LogContext.get() == {}


class TestLogContextManager:
    """Behavioral tests for :func:`log_context`."""

    def test_restores_previous_context_after_block(self) -> None:
        LogContext.set(outer="yes")
        with log_context(inner="yes"):
            assert LogContext.get() == {"outer": "yes", "inner": "yes"}
        assert LogContext.get() == {"outer": "yes"}

    def test_restores_context_after_exception(self) -> None:
        LogContext.set(outer="yes")
        with pytest.raises(RuntimeError), log_context(inner="yes"):
            raise RuntimeError("boom")
        assert LogContext.get() == {"outer": "yes"}


class TestJsonFormatter:
    """Behavioral tests for :class:`JsonFormatter`."""

    def test_emits_minimum_keys(self) -> None:
        logger, buffer = _capture()
        logger.info("hello")
        payload = json.loads(buffer.getvalue().strip())
        assert payload["message"] == "hello"
        assert payload["level"] == "INFO"
        assert "timestamp" in payload
        assert "logger" in payload

    def test_includes_extra_fields(self) -> None:
        logger, buffer = _capture()
        logger.info("hello", extra={"campaign_id": "camp"})
        payload = json.loads(buffer.getvalue().strip())
        assert payload["campaign_id"] == "camp"

    def test_includes_context_filter_fields(self) -> None:
        logger, buffer = _capture()
        with log_context(campaign_id="camp"):
            logger.info("hello")
        payload = json.loads(buffer.getvalue().strip())
        assert payload["campaign_id"] == "camp"

    def test_includes_exception_text(self) -> None:
        logger, buffer = _capture()
        try:
            raise ValueError("nope")
        except ValueError:
            logger.exception("failure")
        payload = json.loads(buffer.getvalue().strip())
        assert "exception" in payload
        assert "ValueError" in payload["exception"]


class TestConfigureLogging:
    """Behavioral tests for :func:`configure_logging`."""

    def test_loads_default_config_without_error(self) -> None:
        configure_logging()
        assert logging.getLogger("lifecycle").level == logging.INFO

    def test_level_override_applies(self) -> None:
        configure_logging(level="DEBUG")
        assert logging.getLogger("lifecycle").level == logging.DEBUG

    def test_missing_config_path_raises(self, tmp_path) -> None:
        with pytest.raises(FileNotFoundError):
            configure_logging(config_path=tmp_path / "nope.yaml")
