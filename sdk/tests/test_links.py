from urllib.parse import unquote

from obs_sdk.run_logging.links import airflow_task_log_url, cloudwatch_log_stream_url, task_log_stream_name

RUN_ID = "manual__2026-12-01T06:00:00.123456+00:00"


def test_airflow_ui_url_matches_airflow_3_format() -> None:
    url = airflow_task_log_url(
        "https://abc.airflow.amazonaws.com/", dag_id="orders_pipeline", run_id=RUN_ID, task_id="aggregate.dbt_build", try_number=2
    )
    assert url == (
        "https://abc.airflow.amazonaws.com/dags/orders_pipeline/runs/"
        "manual__2026-12-01T06%3A00%3A00.123456%2B00%3A00/tasks/aggregate.dbt_build?try_number=2"
    )


def test_airflow_ui_url_for_mapped_task() -> None:
    url = airflow_task_log_url("https://x", dag_id="d", run_id="r", task_id="t", try_number=1, map_index=3)
    assert url == "https://x/dags/d/runs/r/tasks/t/mapped/3?try_number=1"


def test_stream_name_replaces_colons() -> None:
    name = task_log_stream_name(dag_id="orders_pipeline", run_id=RUN_ID, task_id="load", try_number=1)
    assert name == "dag_id=orders_pipeline/run_id=manual__2026-12-01T06_00_00.123456+00_00/task_id=load/attempt=1.log"
    assert ":" not in name


def test_cloudwatch_url_double_encodes_names_for_the_console() -> None:
    stream = "dag_id=d/run_id=r+1/task_id=t/attempt=1.log"
    url = cloudwatch_log_stream_url("us-east-1", "airflow-obs-poc-Task", stream)
    assert url.startswith("https://us-east-1.console.aws.amazon.com/cloudwatch/home?region=us-east-1#logsV2:log-groups/log-group/")
    fragment_stream = url.split("/log-events/")[1]
    assert "/" not in fragment_stream and "%" not in fragment_stream
    assert unquote(unquote(fragment_stream.replace("$", "%"))) == stream
