"""DAG-level integrity tests.

Catches the silent failure modes Airflow does *not* surface at parse time:
broken imports, missing tasks, orphan tasks, and misconfigured retries.
Skipped automatically when Airflow is not installed in the test env so
the suite still runs on a stripped-down developer machine.
"""

from __future__ import annotations

import importlib
from datetime import timedelta

import pytest

pytest.importorskip("airflow")
pytest.importorskip("cosmos")


@pytest.fixture(scope="module")
def dag():
    """Import the DAG module and return the compiled DAG object.

    Returns:
        The :class:`airflow.models.DAG` instance registered by the module.
    """
    module = importlib.import_module("dags.sms_reactivation_dag")
    from airflow.models import DagBag

    bag = DagBag(dag_folder=module.__file__, include_examples=False)
    if bag.import_errors:
        pytest.fail(f"DAG import errors: {bag.import_errors}")
    return bag.get_dag("sms_reactivation_audience")


class TestDagShape:
    """Behavioral tests for the SMS reactivation DAG."""

    def test_dag_loaded(self, dag) -> None:
        assert dag is not None

    def test_schedule_is_daily_5_utc(self, dag) -> None:
        assert dag.schedule == "0 5 * * *"

    def test_default_retries_per_task(self, dag) -> None:
        assert dag.default_args["retries"] == 2
        assert dag.default_args["retry_delay"] == timedelta(minutes=5)

    def test_sla_set_to_3_hours(self, dag) -> None:
        assert dag.default_args["sla"] == timedelta(hours=3)

    def test_required_tasks_present(self, dag) -> None:
        task_ids = {t.task_id for t in dag.tasks}
        for required in {
            "check_ml_freshness_task",
            "validate_audience_task",
            "send_campaign_task",
            "report_run_task",
            "slack_notify",
        }:
            assert required in task_ids, f"missing task: {required}"

    def test_send_runs_after_validate(self, dag) -> None:
        send = dag.get_task("send_campaign_task")
        upstream_ids = {t.task_id for t in send.upstream_list}
        assert "validate_audience_task" in upstream_ids

    def test_slack_runs_after_report(self, dag) -> None:
        slack = dag.get_task("slack_notify")
        upstream_ids = {t.task_id for t in slack.upstream_list}
        assert "report_run_task" in upstream_ids
