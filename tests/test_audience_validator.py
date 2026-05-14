"""Unit tests for :mod:`lifecycle.audience_validator`."""

from __future__ import annotations

import pytest

from lifecycle.audience_validator import (
    AudienceValidationError,
    validate_audience,
)


class TestValidateAudience:
    """Behavioral tests for :func:`validate_audience`."""

    def test_passes_within_normal_range(self) -> None:
        result = validate_audience(1100, [1000, 1050, 950, 1000])
        assert result.passed is True
        assert result.reason == "ok"

    def test_passes_when_no_history_and_size_positive(self) -> None:
        result = validate_audience(500, [])
        assert result.passed is True
        assert result.historical_average == 0.0

    def test_fails_when_audience_empty(self) -> None:
        result = validate_audience(0, [1000, 1050])
        assert result.passed is False
        assert "empty" in result.reason

    def test_fails_when_above_multiplier(self) -> None:
        result = validate_audience(2500, [1000, 1000, 1000], anomaly_multiplier=2.0)
        assert result.passed is False
        assert "exceeds" in result.reason

    def test_passes_at_exact_multiplier(self) -> None:
        result = validate_audience(2000, [1000, 1000], anomaly_multiplier=2.0)
        assert result.passed is True

    def test_rejects_negative_size(self) -> None:
        with pytest.raises(ValueError):
            validate_audience(-1, [])

    def test_rejects_non_positive_multiplier(self) -> None:
        with pytest.raises(ValueError):
            validate_audience(100, [50], anomaly_multiplier=0)

    def test_error_class_is_runtime_error(self) -> None:
        assert issubclass(AudienceValidationError, RuntimeError)
