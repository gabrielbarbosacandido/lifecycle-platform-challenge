"""Persistence of campaign-run summaries to the reporting warehouse.

Each DAG run inserts one row into ``reporting.campaign_run_log`` so the
lifecycle team has a queryable history of every send. The schema is
intentionally narrow — joining back to ``audience_sms_reactivation``
on (campaign_id, as_of_date) recovers the per-renter detail.
"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from google.cloud.bigquery import Client

_LOG = logging.getLogger(__name__)


def write_run_summary(
    bq_client: Client,
    *,
    project_id: str,
    dataset: str,
    table: str,
    campaign_id: str,
    run_date: str,
    audience_size: int,
    metrics: dict[str, Any],
) -> None:
    """Insert a single run-summary row into the reporting table.

    Args:
        bq_client: An initialized BigQuery client.
        project_id: GCP project hosting the reporting dataset.
        dataset: Dataset that holds the reporting table.
        table: Reporting table name (defaults to ``campaign_run_log``).
        campaign_id: ESP-side campaign identifier.
        run_date: Logical date of the DAG run, ISO ``YYYY-MM-DD``.
        audience_size: Row count of the audience that was handed to the sender.
        metrics: The dict returned by
            :func:`lifecycle.campaign_sender.execute_campaign_send`.

    Raises:
        google.api_core.exceptions.GoogleAPIError: If the streaming insert
            returns errors. Caller is expected to retry or surface to alerting.
    """
    table_ref = f"{project_id}.{dataset}.{table}"
    row = {
        "campaign_id": campaign_id,
        "run_date": run_date,
        "audience_size": audience_size,
        "total_sent": int(metrics["total_sent"]),
        "total_failed": int(metrics["total_failed"]),
        "total_skipped": int(metrics["total_skipped"]),
        "elapsed_seconds": float(metrics["elapsed_seconds"]),
    }
    errors = bq_client.insert_rows_json(table_ref, [row])
    if errors:
        _LOG.error(
            "failed to write run summary",
            extra={"table": table_ref, "errors": errors},
        )
        raise RuntimeError(f"insert_rows_json failed: {errors}")

    _LOG.info(
        "run summary persisted",
        extra={"table": table_ref, "row": row},
    )
