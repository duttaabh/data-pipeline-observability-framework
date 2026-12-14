"""Links to a task attempt's logs in the Airflow UI and in CloudWatch.

- Airflow UI: same URL format Airflow 3 uses for TaskInstance.log_url.
- CloudWatch: MWAA writes task logs to log group "airflow-<environment>-Task", one stream per
  attempt, named with Airflow's default log_filename_template and ":" replaced by "_"
  (CloudWatch stream names can't contain ":").
"""

from __future__ import annotations

from urllib.parse import quote


def airflow_task_log_url(
    base_url: str, *, dag_id: str, run_id: str, task_id: str, try_number: int, map_index: int | None = None
) -> str:
    mapped = f"/mapped/{map_index}" if map_index is not None and map_index >= 0 else ""
    return (
        f"{base_url.rstrip('/')}/dags/{quote(dag_id, safe='')}/runs/{quote(run_id, safe='')}"
        f"/tasks/{quote(task_id, safe='')}{mapped}?try_number={try_number}"
    )


def task_log_stream_name(*, dag_id: str, run_id: str, task_id: str, try_number: int, map_index: int | None = None) -> str:
    mapped = f"map_index={map_index}/" if map_index is not None and map_index >= 0 else ""
    name = f"dag_id={dag_id}/run_id={run_id}/task_id={task_id}/{mapped}attempt={try_number}.log"
    return name.replace(":", "_")


def cloudwatch_log_stream_url(region: str, log_group: str, log_stream: str) -> str:
    """CloudWatch console link to one log stream.

    The console reads names from the URL fragment encoded twice, with "%" written as "$".
    """
    return (
        f"https://{region}.console.aws.amazon.com/cloudwatch/home?region={region}"
        f"#logsV2:log-groups/log-group/{_console_encode(log_group)}/log-events/{_console_encode(log_stream)}"
    )


def s3_object_console_url(region: str, bucket: str, key: str) -> str:
    """S3 console page of one object (download, view, metadata)."""
    return (
        f"https://{region}.console.aws.amazon.com/s3/object/{bucket}"
        f"?region={region}&bucketType=general&prefix={quote(key, safe='')}"
    )


def s3_prefix_console_url(region: str, bucket: str, prefix: str) -> str:
    """S3 console listing of a folder (prefix)."""
    return (
        f"https://{region}.console.aws.amazon.com/s3/buckets/{bucket}"
        f"?region={region}&bucketType=general&prefix={quote(prefix, safe='')}&showversions=false"
    )


def _console_encode(value: str) -> str:
    return quote(quote(value, safe=""), safe="").replace("%", "$")
