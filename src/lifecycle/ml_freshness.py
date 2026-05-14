"""Freshness check for the ML score table consumed by Part 4.

The campaign DAG must not send a model-gated audience built from stale
scores. This helper exposes a single function the DAG can call from a
sensor or task to decide whether to wait, fall back to the unscored
audience, or skip the run.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import datetime
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from google.cloud.bigquery import Client

_LOG = logging.getLogger(__name__)


@dataclass(frozen=True)
class MLFreshnessReport:
    """Snapshot of model-table freshness for a given run date.

    Attributes:
        is_fresh: ``True`` when at least one row exists in the model table
            scored on or after the requested ``run_date``.
        latest_scored_at: The most recent ``scored_at`` timestamp observed,
            or ``None`` when the table is empty.
        row_count: Number of rows scored on ``run_date``.
        model_version: The most recent ``model_version`` observed, or
            ``None`` when the table is empty.
    """

    is_fresh: bool
    latest_scored_at: datetime | None
    row_count: int
    model_version: str | None


def check_ml_freshness(
    bq_client: Client,
    *,
    project_id: str,
    dataset: str,
    table: str,
    run_date: str,
) -> MLFreshnessReport:
    """Return whether the ML score table is fresh enough for ``run_date``.

    Freshness is defined as: at least one row in ``project.dataset.table``
    where ``DATE(scored_at) >= run_date``.

    Args:
        bq_client: An initialized BigQuery client.
        project_id: GCP project hosting the model dataset.
        dataset: Dataset containing the score table.
        table: Score table name (e.g. ``renter_send_scores``).
        run_date: Logical run date as ``YYYY-MM-DD``.

    Returns:
        A :class:`MLFreshnessReport` capturing freshness, latest timestamp,
        and the row count for ``run_date``.
    """
    table_ref = f"`{project_id}.{dataset}.{table}`"
    query = f"""
        select
            max(scored_at) as latest_scored_at,
            countif(date(scored_at) >= @run_date) as fresh_row_count,
            any_value(model_version) as model_version
        from {table_ref}
        where date(scored_at) >= date_sub(date(@run_date), interval 7 day)
    """
    job = bq_client.query(
        query,
        job_config=_run_date_param(run_date),
    )
    rows = list(job.result())
    if not rows:
        return MLFreshnessReport(
            is_fresh=False,
            latest_scored_at=None,
            row_count=0,
            model_version=None,
        )

    row = rows[0]
    fresh_count = int(row["fresh_row_count"] or 0)
    report = MLFreshnessReport(
        is_fresh=fresh_count > 0,
        latest_scored_at=row["latest_scored_at"],
        row_count=fresh_count,
        model_version=row["model_version"],
    )
    _LOG.info(
        "ml freshness checked",
        extra={
            "table": table_ref,
            "run_date": run_date,
            "is_fresh": report.is_fresh,
            "latest_scored_at": str(report.latest_scored_at),
            "row_count": report.row_count,
            "model_version": report.model_version,
        },
    )
    return report


def _run_date_param(run_date: str):
    """Build a BigQuery query parameter set carrying ``run_date``.

    Args:
        run_date: Run date as ``YYYY-MM-DD``.

    Returns:
        A ``QueryJobConfig`` ready to pass to ``bq_client.query``.
    """
    from google.cloud import bigquery

    return bigquery.QueryJobConfig(
        query_parameters=[
            bigquery.ScalarQueryParameter("run_date", "DATE", run_date),
        ]
    )
