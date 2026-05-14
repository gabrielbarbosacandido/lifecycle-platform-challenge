"""SMS reactivation campaign — daily orchestration on Airflow 3.

Replaces the manual ~9-hour analyst workflow. Linear pipeline with the
four tasks specified in Part 3, plus the optional ML freshness gate
introduced in Part 4:

    check_ml_freshness  (gate; skipped when ML is disabled)
        └─ build_audience      Task 1: dbt build of silver + gold
            └─ validate_audience   Task 2: empty / spike checks
                └─ send_campaign       Task 3: ESP send via campaign_sender
                    └─ report_and_notify   Task 4: reporting row + Slack

Schedule: daily at 05:00 UTC. Per-task retries (2 attempts, 5-minute
delay) and a DAG-level SLA at 08:00 UTC are configured per the brief.
"""

from __future__ import annotations

from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

from airflow.decorators import dag, task
from airflow.models import Variable
from airflow.providers.slack.operators.slack_webhook import SlackWebhookOperator
from cosmos import (
    DbtTaskGroup,
    ExecutionConfig,
    ProfileConfig,
    ProjectConfig,
    RenderConfig,
)
from cosmos.constants import LoadMode, TestBehavior
from cosmos.profiles import GoogleCloudOauthProfileMapping

from lifecycle.audience_validator import (
    AudienceValidationError,
    validate_audience,
)
from lifecycle.campaign_sender import execute_campaign_send
from lifecycle.logging_config import configure_logging, log_context
from lifecycle.ml_freshness import check_ml_freshness
from lifecycle.notifications import render_campaign_summary
from lifecycle.reporting import write_run_summary

DBT_ROOT = Path(__file__).resolve().parent.parent / "dbt"
DEFAULT_CAMPAIGN_ID = "sms_reactivation"
SENT_LOG_DIR = Path("/opt/airflow/state/sent_logs")

profile_config = ProfileConfig(
    profile_name="lifecycle_marketing",
    target_name="prod",
    profile_mapping=GoogleCloudOauthProfileMapping(
        conn_id="google_cloud_default",
        profile_args={
            "project": "{{ var.value.gcp_project_id }}",
            "dataset": "{{ var.value.dbt_dataset }}",
            "location": "{{ var.value.get('gcp_location', 'US') }}",
        },
    ),
)

project_config = ProjectConfig(dbt_project_path=DBT_ROOT.as_posix())
execution_config = ExecutionConfig(dbt_executable_path="dbt")

render_config = RenderConfig(
    load_method=LoadMode.DBT_LS,
    test_behavior=TestBehavior.AFTER_EACH,
    select=["path:models"],
)


def _airflow_var(key: str, default: Any = None) -> Any:
    """Read an Airflow Variable with a default fallback.

    Args:
        key: Variable name.
        default: Value to return when the variable is missing.

    Returns:
        The variable value, or ``default``.
    """
    return Variable.get(key, default_var=default)


@dag(
    dag_id="sms_reactivation_audience",
    description="Daily build of the SMS reactivation audience and handoff to the ESP.",
    schedule="0 5 * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    sla_miss_callback=None,
    default_args={
        "owner": "lifecycle-marketing",
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
        "sla": timedelta(hours=3),
    },
    tags=["lifecycle", "sms", "reactivation", "dbt", "airflow3"],
    doc_md=__doc__,
)
def sms_reactivation_audience() -> None:
    """Build the daily SMS reactivation audience and ship it to the ESP."""

    @task(retries=2, retry_delay=timedelta(minutes=5))
    def check_ml_freshness_task(**context: Any) -> dict[str, Any]:
        """Gate the run on ML score freshness when ML gating is enabled.

        Reads three Airflow Variables: ``reactivation_use_ml_scores``
        (truthy enables gating), ``ml_dataset``, and
        ``ml_table`` (defaulting to ``renter_send_scores``). When ML is
        enabled and the table is stale, falls back to running without ML
        gating rather than skipping the entire campaign — losing all
        sends is a worse outcome than sending unscored ones.

        Returns:
            A mapping with ``use_ml_scores`` (effective decision for this
            run) and a ``reason`` string for downstream Slack messaging.
        """
        configure_logging()
        run_date = context["ds"]
        with log_context(dag_run_id=context["run_id"], run_date=run_date):
            requested = str(_airflow_var("reactivation_use_ml_scores", "false")).lower() == "true"
            if not requested:
                return {"use_ml_scores": False, "reason": "ml gating disabled by config"}

            from google.cloud import bigquery

            client = bigquery.Client()
            report = check_ml_freshness(
                client,
                project_id=_airflow_var("gcp_project_id"),
                dataset=_airflow_var("ml_dataset", "ml_predictions"),
                table=_airflow_var("ml_table", "renter_send_scores"),
                run_date=run_date,
            )

            if report.is_fresh:
                return {
                    "use_ml_scores": True,
                    "reason": (
                        f"ml table fresh ({report.row_count} rows, "
                        f"version={report.model_version})"
                    ),
                }
            return {
                "use_ml_scores": False,
                "reason": (
                    "ml table stale — falling back to unscored audience to "
                    "avoid losing today's send"
                ),
            }

    ml_decision = check_ml_freshness_task()

    transform = DbtTaskGroup(
        group_id="build_audience",
        project_config=project_config,
        profile_config=profile_config,
        execution_config=execution_config,
        render_config=render_config,
        operator_args={
            "vars": (
                '{"run_date": "{{ ds }}", '
                '"reactivation_use_ml_scores": '
                '{{ ti.xcom_pull(task_ids="check_ml_freshness_task")["use_ml_scores"] | lower }}, '
                '"reactivation_segment": "{{ var.value.get(\'reactivation_segment\', \'default\') }}"}'
            ),
            "install_deps": True,
        },
    )

    @task(retries=2, retry_delay=timedelta(minutes=5))
    def validate_audience_task(**context: Any) -> dict[str, Any]:
        """Block the send when the audience is empty or anomalously large.

        Pulls the latest 14 historical sizes from the reporting table and
        compares them to the row count of the freshly built audience.

        Returns:
            A mapping with ``audience_size``, ``run_date``, and the rendered
            ``reason`` string. The size is forwarded to downstream tasks.

        Raises:
            AudienceValidationError: If validation fails — Airflow marks
                the task and dependent tasks as failed.
        """
        configure_logging()
        run_date = context["ds"]
        with log_context(dag_run_id=context["run_id"], run_date=run_date):
            from google.cloud import bigquery

            client = bigquery.Client()
            project = _airflow_var("gcp_project_id")
            audience_dataset = _airflow_var("dbt_dataset_gold", "gold")
            reporting_dataset = _airflow_var("reporting_dataset", "reporting")

            size_row = next(iter(client.query(
                f"""
                select count(*) as n
                from `{project}.{audience_dataset}.audience_sms_reactivation`
                where as_of_date = date(@run_date)
                """,
                job_config=bigquery.QueryJobConfig(
                    query_parameters=[
                        bigquery.ScalarQueryParameter("run_date", "DATE", run_date),
                    ]
                ),
            ).result()))
            audience_size = int(size_row["n"])

            history_rows = list(client.query(
                f"""
                select audience_size
                from `{project}.{reporting_dataset}.campaign_run_log`
                where campaign_id = @campaign_id
                  and run_date < date(@run_date)
                order by run_date desc
                limit 14
                """,
                job_config=bigquery.QueryJobConfig(
                    query_parameters=[
                        bigquery.ScalarQueryParameter("campaign_id", "STRING", DEFAULT_CAMPAIGN_ID),
                        bigquery.ScalarQueryParameter("run_date", "DATE", run_date),
                    ]
                ),
            ).result())
            history = [int(r["audience_size"]) for r in history_rows]

            result = validate_audience(
                audience_size,
                history,
                anomaly_multiplier=float(_airflow_var("audience_anomaly_multiplier", "2.0")),
            )
            if not result.passed:
                raise AudienceValidationError(result.reason)

            return {
                "audience_size": audience_size,
                "run_date": run_date,
                "reason": result.reason,
            }

    audience_meta = validate_audience_task()

    @task(retries=2, retry_delay=timedelta(minutes=5))
    def send_campaign_task(audience_meta: dict[str, Any], **context: Any) -> dict[str, Any]:
        """Stream the audience from BigQuery and dispatch via the ESP client.

        Args:
            audience_meta: Output of ``validate_audience_task``, carrying
                ``audience_size`` and ``run_date``.

        Returns:
            The metrics dict returned by
            :func:`lifecycle.campaign_sender.execute_campaign_send`.
        """
        configure_logging()
        run_date = audience_meta["run_date"]
        with log_context(
            dag_run_id=context["run_id"],
            run_date=run_date,
            campaign_id=DEFAULT_CAMPAIGN_ID,
        ):
            from google.cloud import bigquery

            from lifecycle.esp_factory import build_esp_client

            client = bigquery.Client()
            project = _airflow_var("gcp_project_id")
            dataset = _airflow_var("dbt_dataset_gold", "gold")
            rows = client.query(
                f"""
                select renter_id, email, phone
                from `{project}.{dataset}.audience_sms_reactivation`
                where as_of_date = date(@run_date)
                """,
                job_config=bigquery.QueryJobConfig(
                    query_parameters=[
                        bigquery.ScalarQueryParameter("run_date", "DATE", run_date),
                    ]
                ),
            ).result()
            audience = [dict(row.items()) for row in rows]

            SENT_LOG_DIR.mkdir(parents=True, exist_ok=True)
            sent_log_path = SENT_LOG_DIR / f"{DEFAULT_CAMPAIGN_ID}__{run_date}.json"

            return execute_campaign_send(
                campaign_id=DEFAULT_CAMPAIGN_ID,
                audience=audience,
                esp_client=build_esp_client(),
                sent_log_path=str(sent_log_path),
            )

    metrics = send_campaign_task(audience_meta)

    @task(retries=2, retry_delay=timedelta(minutes=5))
    def report_run_task(
        audience_meta: dict[str, Any],
        metrics: dict[str, Any],
        ml_decision: dict[str, Any],
        **context: Any,
    ) -> str:
        """Persist the run summary to the reporting table and render the Slack body.

        Args:
            audience_meta: Output of ``validate_audience_task``.
            metrics: Output of ``send_campaign_task``.
            ml_decision: Output of ``check_ml_freshness_task``.

        Returns:
            The Slack message body, forwarded to ``slack_notify`` via XCom.
        """
        configure_logging()
        run_date = audience_meta["run_date"]
        audience_size = audience_meta["audience_size"]
        with log_context(
            dag_run_id=context["run_id"],
            run_date=run_date,
            campaign_id=DEFAULT_CAMPAIGN_ID,
        ):
            from google.cloud import bigquery

            client = bigquery.Client()
            write_run_summary(
                client,
                project_id=_airflow_var("gcp_project_id"),
                dataset=_airflow_var("reporting_dataset", "reporting"),
                table=_airflow_var("reporting_table", "campaign_run_log"),
                campaign_id=DEFAULT_CAMPAIGN_ID,
                run_date=run_date,
                audience_size=audience_size,
                metrics=metrics,
            )

            body = render_campaign_summary(
                campaign_id=DEFAULT_CAMPAIGN_ID,
                run_date=run_date,
                audience_size=audience_size,
                metrics=metrics,
            )
            return f"{body}\n• ML: {ml_decision['reason']}"

    slack_body = report_run_task(audience_meta, metrics, ml_decision)

    notify = SlackWebhookOperator(
        task_id="slack_notify",
        slack_webhook_conn_id="slack_webhook_default",
        message="{{ ti.xcom_pull(task_ids='report_run_task') }}",
        retries=2,
        retry_delay=timedelta(minutes=5),
    )

    ml_decision >> transform >> audience_meta >> metrics >> slack_body >> notify


sms_reactivation_audience()
