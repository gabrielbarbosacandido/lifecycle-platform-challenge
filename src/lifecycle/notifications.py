"""Slack summary message rendering for the lifecycle pipeline.

Splitting the message *building* from the *sending* keeps the formatting
pure and unit-testable. The DAG forwards the rendered text to the
``SlackWebhookOperator`` (or any other sender) without this module
touching the network.
"""

from __future__ import annotations

from typing import Any

_OK_EMOJI: str = ":white_check_mark:"
_WARN_EMOJI: str = ":warning:"
_FAIL_EMOJI: str = ":rotating_light:"


def render_campaign_summary(
    *,
    campaign_id: str,
    run_date: str,
    audience_size: int,
    metrics: dict[str, Any],
) -> str:
    """Build a one-block Slack summary of a campaign run.

    Args:
        campaign_id: ESP-side campaign identifier.
        run_date: Logical date of the DAG run, ISO ``YYYY-MM-DD``.
        audience_size: Row count of the audience that was handed to the sender.
        metrics: The dict returned by
            :func:`lifecycle.campaign_sender.execute_campaign_send`. Must
            contain ``total_sent``, ``total_failed``, ``total_skipped``,
            and ``elapsed_seconds``.

    Returns:
        A multi-line Slack-mrkdwn string ready to post.
    """
    sent = int(metrics["total_sent"])
    failed = int(metrics["total_failed"])
    skipped = int(metrics["total_skipped"])
    elapsed = float(metrics["elapsed_seconds"])

    if failed > 0:
        emoji = _FAIL_EMOJI
        headline = "Campaign send completed with failures"
    elif sent == 0:
        emoji = _WARN_EMOJI
        headline = "Campaign send completed but nothing was sent"
    else:
        emoji = _OK_EMOJI
        headline = "Campaign send completed"

    return (
        f"{emoji} *{headline}*\n"
        f"• Campaign: `{campaign_id}`\n"
        f"• Run date: `{run_date}`\n"
        f"• Audience: {audience_size:,}\n"
        f"• Sent: {sent:,}\n"
        f"• Failed: {failed:,}\n"
        f"• Skipped (already sent): {skipped:,}\n"
        f"• Elapsed: {elapsed:.1f}s"
    )
