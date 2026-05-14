"""Unit tests for :mod:`lifecycle.reporting`."""

from __future__ import annotations

from unittest.mock import MagicMock

import pytest

from lifecycle.reporting import write_run_summary


class TestWriteRunSummary:
    """Behavioral tests for :func:`write_run_summary`."""

    def test_inserts_row_with_expected_shape(self) -> None:
        client = MagicMock()
        client.insert_rows_json.return_value = []

        write_run_summary(
            client,
            project_id="p",
            dataset="reporting",
            table="campaign_run_log",
            campaign_id="camp",
            run_date="2026-05-06",
            audience_size=100,
            metrics={
                "total_sent": 90,
                "total_failed": 5,
                "total_skipped": 5,
                "elapsed_seconds": 12.345,
            },
        )

        client.insert_rows_json.assert_called_once()
        table_ref, rows = client.insert_rows_json.call_args.args
        assert table_ref == "p.reporting.campaign_run_log"
        assert rows == [
            {
                "campaign_id": "camp",
                "run_date": "2026-05-06",
                "audience_size": 100,
                "total_sent": 90,
                "total_failed": 5,
                "total_skipped": 5,
                "elapsed_seconds": 12.345,
            }
        ]

    def test_raises_when_insert_returns_errors(self) -> None:
        client = MagicMock()
        client.insert_rows_json.return_value = [{"index": 0, "errors": ["bad"]}]

        with pytest.raises(RuntimeError, match="insert_rows_json failed"):
            write_run_summary(
                client,
                project_id="p",
                dataset="reporting",
                table="campaign_run_log",
                campaign_id="camp",
                run_date="2026-05-06",
                audience_size=1,
                metrics={
                    "total_sent": 1,
                    "total_failed": 0,
                    "total_skipped": 0,
                    "elapsed_seconds": 0.1,
                },
            )
