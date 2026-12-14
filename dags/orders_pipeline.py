"""Daily Orders to Revenue: the sample ETL pipeline, one order date per run.

Trigger with conf {"order_date": "YYYY-MM-DD"} after orders_source_generator has written that
day's extract. One run at a time, so runs never write silver or gold concurrently.

    read_from_source        source bucket -> bronze bucket (S3 server-side copies)
    cleanse_conform         bronze -> staging.orders (COPY) -> row rules -> silver.orders (MERGE),
                            bad rows -> dq.bad_records
    aggregate.dbt_build     dbt-core: silver.orders -> gold_audit.daily_sales
    aggregate.validate      batch rules on gold_audit.daily_sales (e.g. reconciles with silver)
    ai_validate             AI rules with Amazon Bedrock: logic, integrity, variance, drift
    publish                 gold_audit.daily_sales -> gold.daily_sales for the run's date
    ai_triage               teardown: if anything failed or warned, the likely cause (obs.run_triage)

The data quality rules are in config/dq_rules/orders_pipeline.yml. A blocking rule fails its
task without retries, so nothing downstream runs. AI rules advise (severity warn) unless set to
error, and fail open: a Bedrock problem is recorded as ERROR and the run carries on. ai_triage
is a teardown task, so it runs after a failure too and doesn't change the run's outcome.
"""

from __future__ import annotations

import json
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path

from airflow.sdk import Param, TaskGroup, dag, get_current_context, task, teardown

from obs_sdk.ai import BedrockJudge, TranscriptStore, triage_run
from obs_sdk.data_quality import DataQualityError, RuleEngine, raise_if_blocking
from obs_sdk.integrations.airflow import dag_callbacks, fail_task, log_metrics, step_ref, task_callbacks, task_log_links
from orders_lib import pipeline, reference

DBT_PROJECT = Path(__file__).resolve().parent / "dbt" / "orders_dbt"
# demo_ai_error sends the AI checks to a model ID that doesn't exist, so Bedrock rejects the call.
DEMO_INVALID_MODEL_ID = "obs-demo.invalid-model-v0"
# Source attributes the triage breaks quarantined rows down by.
TRIAGE_BREAKDOWN = ["country", "channel"]


def _order_date():
    return reference.parse_order_date(get_current_context()["params"]["order_date"])


def _pipeline_run_id() -> str:
    context = get_current_context()
    return f"{context['dag'].dag_id}/{context['run_id']}"


def _rule_engine(settings: pipeline.Settings) -> RuleEngine:
    """Data quality rules of the current task, with the run's order date for rule SQL."""
    return RuleEngine(settings.store(), step_ref(get_current_context()), run_values={"order_date": _order_date().isoformat()})


def _judge(settings: pipeline.Settings, *, allow_demo_error: bool = False) -> BedrockJudge:
    model_id = os.environ["AIRFLOW__OBS__BEDROCK_MODEL_ID"]
    if allow_demo_error and get_current_context()["params"].get("demo_ai_error"):
        model_id = DEMO_INVALID_MODEL_ID
    return BedrockJudge(model_id, settings.region)


def _transcripts(settings: pipeline.Settings) -> TranscriptStore | None:
    bucket = os.environ.get("AIRFLOW__OBS__ARTIFACTS_BUCKET", "").strip()
    return TranscriptStore(bucket, settings.region) if bucket else None


def _fail_if_blocked(outcome: pipeline.StepOutcome) -> dict:
    """Fail the task, without retries, if a blocking rule failed. Returns a status per rule."""
    summary = {r.rule.rule_id: r.status for r in outcome.results}
    try:
        raise_if_blocking(outcome.results)
    except DataQualityError as error:
        fail_task(error)
    return summary


@dag(
    dag_id="orders_pipeline",
    schedule=None,
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    default_args={
        **task_callbacks(),
        "retries": 1,
        "retry_delay": timedelta(minutes=1),
        "execution_timeout": timedelta(hours=1),
    },
    params={
        "order_date": Param(type="string", format="date", description="Order date to load (YYYY-MM-DD)"),
        "demo_logic_bug": Param(
            "none",
            enum=["none", "include_cancelled", "avg_per_customer"],
            description=(
                "Demo only: build gold with a known logic bug. include_cancelled breaks the totals "
                "(the reconciliation rule catches it); avg_per_customer keeps the totals right but "
                "computes avg_order_value per customer (only the AI logic check catches it)."
            ),
        ),
        "demo_ai_error": Param(
            False,
            type="boolean",
            description="Demo only: make the AI checks' Bedrock calls fail, to show that AI rules fail open.",
        ),
    },
    tags=["orders", "pipeline"],
    doc_md=__doc__,
    **dag_callbacks(),
)
def orders_pipeline():
    @task
    def read_from_source() -> dict:
        result = pipeline.read_from_source(pipeline.Settings.from_env(), _order_date())
        log_metrics(
            records_read=result["rows"],
            records_inserted=result["rows"],
            details={"files": result["files"], "bytes": result["bytes"]},
        )
        return result

    @task
    def cleanse_conform() -> dict:
        settings = pipeline.Settings.from_env()
        outcome = pipeline.cleanse_conform(
            settings, _order_date(), _rule_engine(settings), links=task_log_links(get_current_context())
        )
        counts = outcome.counts
        log_metrics(
            records_read=counts["staged"],
            records_inserted=counts["inserted"],
            records_updated=counts["updated"],
            records_rejected=counts["rejected"],
        )
        return {**counts, "rules": _fail_if_blocked(outcome)}

    with TaskGroup("aggregate") as aggregate:

        @task
        def dbt_build() -> list[dict]:
            from obs_sdk.integrations.dbt import run_dbt

            env = os.environ
            results = run_dbt(
                get_current_context(),
                project_dir=DBT_PROJECT,
                command=[
                    "build",
                    "--select", "daily_sales",
                    "--vars", json.dumps({
                        "order_date": _order_date().isoformat(),
                        "demo_logic_bug": get_current_context()["params"].get("demo_logic_bug", "none"),
                    }),
                    "--target", "mwaa",
                ],
                dbt_executable=f"{env['DBT_VENV_PATH']}/bin/dbt",
                env={
                    "DBT_REDSHIFT_HOST": env["AIRFLOW__OBS__REDSHIFT_HOST"],
                    "DBT_REDSHIFT_DATABASE": env["AIRFLOW__OBS__REDSHIFT_DATABASE"],
                    "DBT_REDSHIFT_WORKGROUP": env["AIRFLOW__OBS__REDSHIFT_WORKGROUP"],
                    "DBT_REDSHIFT_SCHEMA": "gold_audit",
                    "DBT_AWS_REGION": env["AIRFLOW__OBS__AWS_REGION"],
                },
            )
            # dbt reports rows for incremental runs, but not for the run that creates the table.
            if all(r.rows_affected is None for r in results):
                log_metrics(records_inserted=pipeline.audit_row_count(pipeline.Settings.from_env(), _order_date()))
            return [{"model": r.name, "status": r.status, "rows": r.rows_affected, "compiled_code": r.compiled_code}
                    for r in results if r.resource_type == "model"]

        @task
        def validate() -> dict:
            settings = pipeline.Settings.from_env()
            outcome = pipeline.validate(_rule_engine(settings), links=task_log_links(get_current_context()))
            return _fail_if_blocked(outcome)

        dbt_build() >> validate()

    @task
    def ai_validate() -> dict:
        from obs_sdk.integrations.dbt import model_docs

        settings = pipeline.Settings.from_env()
        context = get_current_context()
        built = context["ti"].xcom_pull(task_ids="aggregate.dbt_build") or []
        dbt_models = {
            m["model"]: {"compiled_sql": m.get("compiled_code"), "docs": model_docs(DBT_PROJECT, m["model"])} for m in built
        }
        outcome = pipeline.ai_validate(
            _rule_engine(settings),
            _judge(settings, allow_demo_error=True),
            dbt_models=dbt_models,
            transcripts=_transcripts(settings),
            links=task_log_links(context),
        )
        log_metrics(details={"ai_rules": outcome.counts})
        return _fail_if_blocked(outcome)

    @task
    def publish() -> int:
        rows = pipeline.publish(pipeline.Settings.from_env(), _order_date(), _pipeline_run_id())
        log_metrics(records_inserted=rows)
        return rows

    @teardown
    def ai_triage() -> dict | None:
        settings = pipeline.Settings.from_env()
        row = triage_run(
            settings.store(), _judge(settings), step_ref(get_current_context()),
            transcripts=_transcripts(settings), breakdown=TRIAGE_BREAKDOWN,
        )
        return None if row is None else {k: row.get(k) for k in ("status", "category", "likely_cause", "summary")}

    published = read_from_source() >> cleanse_conform() >> aggregate >> ai_validate() >> publish()
    published >> ai_triage()


orders_pipeline()
