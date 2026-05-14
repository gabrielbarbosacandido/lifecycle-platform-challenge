"""Unit tests for :mod:`lifecycle.notifications`."""

from __future__ import annotations

from lifecycle.notifications import render_campaign_summary


class TestRenderCampaignSummary:
    """Behavioral tests for :func:`render_campaign_summary`."""

    def test_success_emits_check_emoji(self) -> None:
        body = render_campaign_summary(
            campaign_id="camp",
            run_date="2026-05-06",
            audience_size=10,
            metrics={
                "total_sent": 10,
                "total_failed": 0,
                "total_skipped": 0,
                "elapsed_seconds": 1.5,
            },
        )
        assert ":white_check_mark:" in body
        assert "completed" in body
        assert "`camp`" in body
        assert "`2026-05-06`" in body

    def test_failure_emits_red_emoji(self) -> None:
        body = render_campaign_summary(
            campaign_id="camp",
            run_date="2026-05-06",
            audience_size=10,
            metrics={
                "total_sent": 5,
                "total_failed": 5,
                "total_skipped": 0,
                "elapsed_seconds": 1.5,
            },
        )
        assert ":rotating_light:" in body
        assert "failures" in body

    def test_zero_sent_emits_warn_emoji(self) -> None:
        body = render_campaign_summary(
            campaign_id="camp",
            run_date="2026-05-06",
            audience_size=10,
            metrics={
                "total_sent": 0,
                "total_failed": 0,
                "total_skipped": 10,
                "elapsed_seconds": 0.1,
            },
        )
        assert ":warning:" in body
        assert "nothing was sent" in body

    def test_thousands_separator_present(self) -> None:
        body = render_campaign_summary(
            campaign_id="camp",
            run_date="2026-05-06",
            audience_size=1234567,
            metrics={
                "total_sent": 1000,
                "total_failed": 0,
                "total_skipped": 0,
                "elapsed_seconds": 12.345,
            },
        )
        assert "1,234,567" in body
        assert "1,000" in body
