"""Unit tests for :mod:`lifecycle.ml_freshness`."""

from __future__ import annotations

from datetime import datetime, timezone
from unittest.mock import MagicMock

from lifecycle.ml_freshness import MLFreshnessReport, check_ml_freshness


def _row(**kwargs: object) -> MagicMock:
    """Build a mock BigQuery row that supports dict-style access."""
    row = MagicMock()
    row.__getitem__.side_effect = lambda key: kwargs[key]
    return row


def _client(rows: list[MagicMock]) -> MagicMock:
    """Build a fake BigQuery client whose ``query`` returns ``rows``."""
    client = MagicMock()
    client.query.return_value.result.return_value = rows
    return client


class TestCheckMLFreshness:
    """Behavioral tests for :func:`check_ml_freshness`."""

    def test_returns_fresh_when_rows_present(self) -> None:
        rows = [
            _row(
                latest_scored_at=datetime(2026, 5, 6, tzinfo=timezone.utc),
                fresh_row_count=42,
                model_version="reactivation_v1",
            )
        ]
        client = _client(rows)

        report = check_ml_freshness(
            client,
            project_id="p",
            dataset="ml_predictions",
            table="renter_send_scores",
            run_date="2026-05-06",
        )
        assert isinstance(report, MLFreshnessReport)
        assert report.is_fresh is True
        assert report.row_count == 42
        assert report.model_version == "reactivation_v1"

    def test_returns_stale_when_count_zero(self) -> None:
        rows = [
            _row(
                latest_scored_at=datetime(2026, 5, 5, tzinfo=timezone.utc),
                fresh_row_count=0,
                model_version="reactivation_v1",
            )
        ]
        report = check_ml_freshness(
            _client(rows),
            project_id="p",
            dataset="ml_predictions",
            table="renter_send_scores",
            run_date="2026-05-06",
        )
        assert report.is_fresh is False
        assert report.row_count == 0

    def test_returns_empty_report_when_table_returns_no_rows(self) -> None:
        report = check_ml_freshness(
            _client([]),
            project_id="p",
            dataset="ml_predictions",
            table="renter_send_scores",
            run_date="2026-05-06",
        )
        assert report.is_fresh is False
        assert report.latest_scored_at is None
        assert report.row_count == 0
        assert report.model_version is None

    def test_handles_null_count(self) -> None:
        rows = [
            _row(
                latest_scored_at=None,
                fresh_row_count=None,
                model_version=None,
            )
        ]
        report = check_ml_freshness(
            _client(rows),
            project_id="p",
            dataset="ml_predictions",
            table="renter_send_scores",
            run_date="2026-05-06",
        )
        assert report.is_fresh is False
        assert report.row_count == 0
