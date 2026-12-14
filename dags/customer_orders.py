"""Customer Orders: gold.fct_customer_orders, one row per order with the customer version of its date.

Trigger with conf {"order_date": "YYYY-MM-DD"} after Daily Orders to Revenue (orders_pipeline)
and Customer Dimension (customer_dimension) have published that date. One run at a time.

    check_upstream    both upstream pipelines' latest runs for the date succeeded and published it
    build.dbt_build   dbt-core: silver.orders + gold.dim_customer -> gold_audit.fct_customer_orders
    build.validate    batch rules: every order once, amounts match silver, every order has its version
    ai_validate       AI rules with Amazon Bedrock: the model's logic, volume against recent days
    publish           gold_audit.fct_customer_orders -> gold.fct_customer_orders for the date
    ai_triage         teardown: if anything failed or warned, the likely cause (obs.run_triage)

Rules: config/dq_rules/customer_orders.yml. A failed upstream fails check_upstream without
retries, so the cause shows on this pipeline's run too.
"""

from __future__ import annotations

import json
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path

from airflow.sdk import Param, TaskGroup, dag, get_current_context, task, teardown

from customer_lib import facts, tasks
from obs_sdk.ai import triage_run
from obs_sdk.integrations.airflow import dag_callbacks, fail_task, log_metrics, step_ref, task_callbacks, task_log_links
from orders_lib import pipeline, reference
from orders_lib.pipeline import Settings

DBT_PROJECT = Path(__file__).resolve().parent / "dbt" / "customer_dbt"


def _order_date():
    return reference.parse_order_date(get_current_context()["params"]["order_date"])


def _engine(settings: Settings):
    return tasks.rule_engine(settings, {"order_date": _order_date().isoformat()})


@dag(
    dag_id="customer_orders",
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
        "order_date": Param(type="string", format="date", description="Order date to build (YYYY-MM-DD)"),
        "demo_logic_bug": Param(
            "none",
            enum=["none", "strict_validity"],
            description=(
                "Demo only: build the fact with a known logic bug. strict_validity joins the customer "
                "version with valid_from < order_date, so orders of customers who changed that day get "
                "no version (the validate rule catches it)."
            ),
        ),
    },
    tags=["customers", "orders", "pipeline"],
    doc_md=__doc__,
    **dag_callbacks(),
)
def customer_orders():
    @task
    def check_upstream() -> dict:
        try:
            return facts.check_upstream(Settings.from_env(), _order_date())
        except facts.UpstreamNotReadyError as error:
            fail_task(error)  # retrying won't help until the upstream is fixed

    with TaskGroup("build") as build:

        @task
        def dbt_build() -> list[dict]:
            from obs_sdk.integrations.dbt import run_dbt

            env = os.environ
            results = run_dbt(
                get_current_context(),
                project_dir=DBT_PROJECT,
                command=[
                    "build",
                    "--select", "fct_customer_orders",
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
            # dbt doesn't report rows for a table materialization.
            if all(r.rows_affected is None for r in results):
                log_metrics(records_inserted=facts.audit_row_count(Settings.from_env(), _order_date()))
            return [{"model": r.name, "status": r.status, "rows": r.rows_affected, "compiled_code": r.compiled_code}
                    for r in results if r.resource_type == "model"]

        @task
        def validate() -> dict:
            settings = Settings.from_env()
            outcome = pipeline.validate(_engine(settings), links=task_log_links(get_current_context()))
            return tasks.fail_if_blocked(outcome)

        dbt_build() >> validate()

    @task
    def ai_validate() -> dict:
        from obs_sdk.integrations.dbt import model_docs

        settings = Settings.from_env()
        context = get_current_context()
        built = context["ti"].xcom_pull(task_ids="build.dbt_build") or []
        dbt_models = {m["model"]: {"compiled_sql": m.get("compiled_code"), "docs": model_docs(DBT_PROJECT, m["model"])}
                      for m in built}
        outcome = pipeline.ai_validate(_engine(settings), tasks.judge(settings), dbt_models=dbt_models,
                                       transcripts=tasks.transcripts(settings), links=task_log_links(context))
        log_metrics(details={"ai_rules": outcome.counts})
        return tasks.fail_if_blocked(outcome)

    @task
    def publish() -> int:
        rows = facts.publish(Settings.from_env(), _order_date(), tasks.pipeline_run_id())
        log_metrics(records_inserted=rows)
        return rows

    @teardown
    def ai_triage() -> dict | None:
        settings = Settings.from_env()
        row = triage_run(settings.store(), tasks.judge(settings), step_ref(get_current_context()),
                         transcripts=tasks.transcripts(settings))
        return None if row is None else {k: row.get(k) for k in ("status", "category", "likely_cause", "summary")}

    published = check_upstream() >> build >> ai_validate() >> publish()
    published >> ai_triage()


customer_orders()
