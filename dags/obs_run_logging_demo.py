"""Phase 2 demo: shared run logging for success, retry and failure.

Trigger it manually. Every task attempt is logged to obs.run_events by the SDK callbacks:

- ingest_orders succeeds and reports record counts.
- transform_orders fails on its first attempt (simulated transient error) and succeeds on retry.
- publish_orders succeeds, or fails if the run is triggered with fail_publish=true.

Check the results in Redshift:

    select * from obs.run_stats where pipeline_id = 'obs_run_logging_demo' order by start_ts;
    select * from obs.pipeline_run_stats where pipeline_id = 'obs_run_logging_demo';
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

from airflow.sdk import Param, dag, get_current_context, task

from obs_sdk.integrations.airflow import dag_callbacks, log_metrics, task_callbacks

SOURCE_ROWS = 1000
REJECTED_ROWS = 20


@dag(
    dag_id="obs_run_logging_demo",
    schedule=None,
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    default_args={**task_callbacks(), "retries": 1, "retry_delay": timedelta(seconds=15)},
    params={
        "fail_publish": Param(False, type="boolean", description="Make publish_orders fail, to demo failure logging"),
    },
    tags=["observability", "demo"],
    doc_md=__doc__,
    **dag_callbacks(),
)
def obs_run_logging_demo():
    @task
    def ingest_orders() -> int:
        log_metrics(records_read=SOURCE_ROWS, records_inserted=SOURCE_ROWS)
        return SOURCE_ROWS

    @task
    def transform_orders(rows: int) -> int:
        if get_current_context()["ti"].try_number == 1:
            raise RuntimeError("Simulated transient error: source API timed out (the retry succeeds)")
        cleansed = rows - REJECTED_ROWS
        log_metrics(records_read=rows, records_inserted=cleansed, records_rejected=REJECTED_ROWS)
        return cleansed

    @task(retries=0)
    def publish_orders(rows: int) -> None:
        if get_current_context()["params"]["fail_publish"]:
            raise ValueError("Simulated failure: target table gold.daily_sales is locked")
        log_metrics(records_read=rows, records_inserted=1)

    publish_orders(transform_orders(ingest_orders()))


obs_run_logging_demo()
