"""Audience validation: pre-flight checks before contacting the ESP.

The DAG calls :func:`validate_audience` after the dbt build. It blocks the
send when the audience is empty (manual investigation needed) or when the
size is more than ``anomaly_multiplier`` times the recent historical
average (almost always an upstream data bug — e.g., the suppression list
silently became empty).

Both invariants surfaced as failure modes during the prior manual
workflow, so we encode them as task-level gates rather than relying on
the analyst to eyeball the row count.
"""

from __future__ import annotations

import logging
import statistics
from dataclasses import dataclass

_LOG = logging.getLogger(__name__)


class AudienceValidationError(RuntimeError):
    """Raised when the audience fails validation and the send must be blocked."""


@dataclass(frozen=True)
class ValidationResult:
    """Outcome of a single :func:`validate_audience` invocation.

    Attributes:
        audience_size: Number of recipients in the audience under check.
        historical_average: Mean of ``historical_sizes``. ``0`` when the
            list is empty.
        anomaly_multiplier: Configured threshold used during validation.
        passed: ``True`` when neither invariant was violated.
        reason: Human-readable summary suitable for Slack/log lines.
    """

    audience_size: int
    historical_average: float
    anomaly_multiplier: float
    passed: bool
    reason: str


def validate_audience(
    audience_size: int,
    historical_sizes: list[int],
    *,
    anomaly_multiplier: float = 2.0,
) -> ValidationResult:
    """Apply pre-send invariants to the audience size.

    Args:
        audience_size: Row count of the freshly built audience.
        historical_sizes: Audience sizes from prior successful runs of the
            same campaign. Used to detect anomalous spikes. May be empty
            for the very first run; in that case the spike check is
            skipped (only the empty-audience check applies).
        anomaly_multiplier: Multiplier on the historical average above
            which the audience is treated as anomalous. Defaults to ``2.0``
            per the brief.

    Returns:
        A :class:`ValidationResult` describing the outcome. The DAG raises
        :class:`AudienceValidationError` when ``passed`` is ``False``.

    Raises:
        ValueError: If ``audience_size`` is negative or
            ``anomaly_multiplier`` is not strictly positive.
    """
    if audience_size < 0:
        raise ValueError(f"audience_size must be >= 0, got {audience_size}")
    if anomaly_multiplier <= 0:
        raise ValueError(
            f"anomaly_multiplier must be > 0, got {anomaly_multiplier}"
        )

    historical_average = (
        statistics.fmean(historical_sizes) if historical_sizes else 0.0
    )

    if audience_size == 0:
        return ValidationResult(
            audience_size=audience_size,
            historical_average=historical_average,
            anomaly_multiplier=anomaly_multiplier,
            passed=False,
            reason="audience is empty — likely upstream data issue",
        )

    if historical_sizes and audience_size > anomaly_multiplier * historical_average:
        return ValidationResult(
            audience_size=audience_size,
            historical_average=historical_average,
            anomaly_multiplier=anomaly_multiplier,
            passed=False,
            reason=(
                f"audience size {audience_size} exceeds "
                f"{anomaly_multiplier}x historical average "
                f"({historical_average:.0f})"
            ),
        )

    return ValidationResult(
        audience_size=audience_size,
        historical_average=historical_average,
        anomaly_multiplier=anomaly_multiplier,
        passed=True,
        reason="ok",
    )
