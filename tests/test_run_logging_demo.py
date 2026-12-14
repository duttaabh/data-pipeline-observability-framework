"""Phase 2 acceptance test, locally: run the demo DAG with Airflow's real task runner (dag.test())
and check what the obs views report. The obs tables live in DuckDB instead of Redshift.
"""

from __future__ import annotations

from datetime import timedelta

import pytest
from conftest import INVENTORY_DIR, SQL_DIR

from obs_sdk.integrations import airflow as obs_airflow
from obs_sdk.inventory import load_inventory_dir, sync_inventory
from obs_sdk.run_logging import RunLogger
from obs_sdk.settings import ObsSettings
from obs_sdk.testing import DuckDBStore

SETTINGS = ObsSettings(
    region="us-east-1",
    redshift_workgroup="obs-poc",
    redshift_database="analytics",
    mwaa_environment_name="obs-poc",
    airflow_base_url="https://example.airflow.amazonaws.com",
)


@pytest.fixture
def store(airflow_db, dag_bag):
    store = DuckDBStore(SQL_DIR)
    sync_inventory(store, load_inventory_dir(INVENTORY_DIR))
    # raise_errors makes a broken write fail the test instead of only logging a warning.
    obs_airflow.configure(RunLogger(store, raise_errors=True), SETTINGS)
    # Don't wait 15 seconds for the retry.
    dag_bag.dags["obs_run_logging_demo"].get_task("transform_orders").retry_delay = timedelta(0)
    yield store
    obs_airflow.reset()


def run_demo(dag_bag, *, fail_publish: bool):
    return dag_bag.dags["obs_run_logging_demo"].test(run_conf={"fail_publish": fail_publish})


def test_successful_run_with_a_retry(store, dag_bag) -> None:
    dag_run = run_demo(dag_bag, fail_publish=False)
    assert dag_run.state == "success"

    steps = store.query(
        "select step_id, step_business_name, attempt, status, records_read, records_inserted, records_rejected, "
        "error_message, airflow_log_url, cloudwatch_log_url, registered from obs.run_stats order by start_ts, attempt"
    )
    assert [(s["step_id"], s["attempt"], s["status"]) for s in steps] == [
        ("ingest_orders", 1, "SUCCESS"),
        ("transform_orders", 1, "UP_FOR_RETRY"),
        ("transform_orders", 2, "SUCCESS"),
        ("publish_orders", 1, "SUCCESS"),
    ]
    ingest, failed_attempt, transform, publish = steps
    assert ingest["step_business_name"] == "Ingest orders from source"
    assert (ingest["records_read"], ingest["records_inserted"]) == (1000, 1000)
    assert (transform["records_inserted"], transform["records_rejected"]) == (980, 20)
    assert failed_attempt["error_message"].startswith("RuntimeError: Simulated transient error")
    assert all(s["registered"] for s in steps)
    assert transform["airflow_log_url"].startswith("https://example.airflow.amazonaws.com/dags/obs_run_logging_demo/runs/")
    assert transform["airflow_log_url"].endswith("/tasks/transform_orders?try_number=2")
    assert transform["cloudwatch_log_url"].startswith("https://us-east-1.console.aws.amazon.com/cloudwatch/")

    (run,) = store.query("select * from obs.pipeline_run_stats")
    assert run["pipeline_business_name"] == "Run Logging Demo"
    assert run["status"] == "SUCCESS"
    assert (run["steps_expected"], run["steps_run"], run["retried_attempts"], run["failed_attempts"]) == (3, 3, 1, 0)
    assert run["sla_breached"] is False


def test_failed_run(store, dag_bag) -> None:
    dag_run = run_demo(dag_bag, fail_publish=True)
    assert dag_run.state == "failed"

    (publish,) = store.query("select status, error_message from obs.run_stats where step_id = 'publish_orders'")
    assert publish["status"] == "FAILED"
    assert publish["error_message"] == "ValueError: Simulated failure: target table gold.daily_sales is locked"

    (run,) = store.query("select status, failed_attempts from obs.pipeline_run_stats")
    assert (run["status"], run["failed_attempts"]) == ("FAILED", 1)
