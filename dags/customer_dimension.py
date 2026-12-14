"""Customer Dimension: the CRM's daily customer changes into gold.dim_customer (SCD type 2).

Trigger with conf {"business_date": "YYYY-MM-DD"} after customer_source_generator has written
that day's changes. Apply dates in order, one run at a time.

    read_from_source   source bucket -> bronze (the change file; the CRM snapshot once)
    stage_changes      bronze -> staging.customer_changes (COPY) -> row rules -> silver.customer_changes,
                       bad rows -> dq.bad_records
    build_dimension    gold.dim_customer + the day's changes -> gold_audit.dim_customer
    validate           batch rules on gold_audit.dim_customer (one current version, no gaps, ...)
    ai_validate        AI rules with Amazon Bedrock: change volume against recent days
    publish            gold_audit.dim_customer -> gold.dim_customer; the date -> gold.dim_customer_loads
    ai_triage          teardown: if anything failed or warned, the likely cause (obs.run_triage)

Rules: config/dq_rules/customer_dimension.yml. customer_orders reads the published dimension.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

from airflow.sdk import Param, dag, get_current_context, task, teardown

from customer_lib import dimension, reference, tasks
from obs_sdk.ai import triage_run
from obs_sdk.integrations.airflow import dag_callbacks, fail_task, log_metrics, step_ref, task_callbacks, task_log_links
from orders_lib import pipeline
from orders_lib.pipeline import Settings

TRIAGE_BREAKDOWN = ["change_type", "segment"]


def _business_date():
    return reference.parse_business_date(get_current_context()["params"]["business_date"])


def _engine(settings: Settings):
    return tasks.rule_engine(settings, {"business_date": _business_date().isoformat()})


@dag(
    dag_id="customer_dimension",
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
    params={"business_date": Param(type="string", format="date", description="Business date of the changes (YYYY-MM-DD)")},
    tags=["customers", "pipeline"],
    doc_md=__doc__,
    **dag_callbacks(),
)
def customer_dimension():
    @task
    def read_from_source() -> dict:
        result = dimension.read_from_source(Settings.from_env(), _business_date())
        log_metrics(records_read=result["rows"], records_inserted=result["rows"], details=result)
        return result

    @task
    def stage_changes() -> dict:
        settings = Settings.from_env()
        outcome = dimension.stage_changes(settings, _business_date(), _engine(settings),
                                          links=task_log_links(get_current_context()))
        counts = outcome.counts
        log_metrics(records_read=counts["staged"], records_inserted=counts["inserted"], records_rejected=counts["rejected"])
        return {**counts, "rules": tasks.fail_if_blocked(outcome)}

    @task
    def build_dimension() -> dict:
        try:
            counts = dimension.build_dimension(Settings.from_env(), _business_date(), tasks.pipeline_run_id())
        except dimension.DimensionOrderError as error:
            fail_task(error)  # retrying won't help
        log_metrics(records_read=counts["changes"], records_inserted=counts["new_versions"],
                    details={key: counts[key] for key in ("customers", "versions", "new_customers", "unchanged")})
        return counts

    @task
    def validate() -> dict:
        settings = Settings.from_env()
        outcome = pipeline.validate(_engine(settings), links=task_log_links(get_current_context()))
        return tasks.fail_if_blocked(outcome)

    @task
    def ai_validate() -> dict:
        settings = Settings.from_env()
        outcome = pipeline.ai_validate(_engine(settings), tasks.judge(settings), dbt_models={},
                                       transcripts=tasks.transcripts(settings), links=task_log_links(get_current_context()))
        log_metrics(details={"ai_rules": outcome.counts})
        return tasks.fail_if_blocked(outcome)

    @task
    def publish() -> dict:
        counts = dimension.publish(Settings.from_env(), _business_date(), tasks.pipeline_run_id())
        log_metrics(records_inserted=counts["new_versions"], details=counts)
        return counts

    @teardown
    def ai_triage() -> dict | None:
        settings = Settings.from_env()
        row = triage_run(settings.store(), tasks.judge(settings), step_ref(get_current_context()),
                         transcripts=tasks.transcripts(settings), breakdown=TRIAGE_BREAKDOWN)
        return None if row is None else {k: row.get(k) for k in ("status", "category", "likely_cause", "summary")}

    published = read_from_source() >> stage_changes() >> build_dimension() >> validate() >> ai_validate() >> publish()
    published >> ai_triage()


customer_dimension()
