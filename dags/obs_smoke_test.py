"""Phase 1 smoke test: proves MWAA can reach everything the pipeline needs.

Trigger it manually from the Airflow UI after `cdk deploy`. All three tasks must succeed:

- redshift_data_api: runs a query through the Redshift Data API with IAM auth.
- dbt_debug: runs dbt (installed by the MWAA startup script) against Redshift over port 5439.
- bedrock_converse: makes one on-demand Converse call to the configured model.

Settings come from the "obs" Airflow configuration options set by the CDK stack,
which MWAA exposes as AIRFLOW__OBS__<KEY> environment variables.
"""

from __future__ import annotations

import logging
import os
import time
from datetime import datetime, timezone

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import dag, task

from obs_sdk.integrations.airflow import dag_callbacks, task_callbacks

log = logging.getLogger(__name__)

STATEMENT_TIMEOUT_SECONDS = 300
POLL_INTERVAL_SECONDS = 2

# Copies the read-only dbt project from the DAGs folder to a temp dir (dbt writes target/
# and logs/), maps the Airflow settings to the variables profiles.yml reads, then checks
# that the project parses and that dbt can connect.
DBT_SMOKE_COMMAND = """
set -euo pipefail
: "${DBT_VENV_PATH:?DBT_VENV_PATH is not set; check that the MWAA startup script ran}"
WORK_DIR="$(mktemp -d /tmp/dbt-smoke-XXXXXX)"
trap 'rm -rf "$WORK_DIR"' EXIT
cp -R "${AIRFLOW_HOME:-/usr/local/airflow}/dags/dbt/orders_dbt" "$WORK_DIR/"
cd "$WORK_DIR/orders_dbt"
export DBT_REDSHIFT_HOST="$AIRFLOW__OBS__REDSHIFT_HOST"
export DBT_REDSHIFT_DATABASE="$AIRFLOW__OBS__REDSHIFT_DATABASE"
export DBT_REDSHIFT_WORKGROUP="$AIRFLOW__OBS__REDSHIFT_WORKGROUP"
export DBT_AWS_REGION="$AIRFLOW__OBS__AWS_REGION"
"$DBT_VENV_PATH/bin/dbt" --version
"$DBT_VENV_PATH/bin/dbt" parse --project-dir . --profiles-dir .
"$DBT_VENV_PATH/bin/dbt" debug --connection --project-dir . --profiles-dir .
"""


def obs_setting(key: str) -> str:
    """Read a setting from the "obs" section of the Airflow configuration options."""
    env_var = f"AIRFLOW__OBS__{key.upper()}"
    value = os.environ.get(env_var, "").strip()
    if not value:
        raise RuntimeError(f"{env_var} is not set; check the MWAA environment's Airflow configuration options")
    return value


@dag(
    dag_id="obs_smoke_test",
    schedule=None,
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    # Logged like every other DAG. On the very first run, before `warehouse.py setup` has created
    # the obs schema, the callbacks can't write and only log a warning (they're fail-open).
    default_args={**task_callbacks(), "retries": 0},
    tags=["observability", "smoke-test"],
    doc_md=__doc__,
    **dag_callbacks(),
)
def obs_smoke_test():
    @task
    def redshift_data_api() -> dict[str, str]:
        import boto3

        client = boto3.client("redshift-data", region_name=obs_setting("aws_region"))
        statement = client.execute_statement(
            WorkgroupName=obs_setting("redshift_workgroup"),
            Database=obs_setting("redshift_database"),
            Sql="select 1 as ok, current_user as db_user",
        )
        statement_id = statement["Id"]

        deadline = time.monotonic() + STATEMENT_TIMEOUT_SECONDS
        while True:
            description = client.describe_statement(Id=statement_id)
            status = description["Status"]
            if status == "FINISHED":
                break
            if status in ("FAILED", "ABORTED"):
                raise RuntimeError(f"Statement {statement_id} {status}: {description.get('Error')}")
            if time.monotonic() > deadline:
                client.cancel_statement(Id=statement_id)
                raise TimeoutError(f"Statement {statement_id} still {status} after {STATEMENT_TIMEOUT_SECONDS}s")
            time.sleep(POLL_INTERVAL_SECONDS)

        row = client.get_statement_result(Id=statement_id)["Records"][0]
        ok, db_user = row[0]["longValue"], row[1]["stringValue"]
        if ok != 1:
            raise RuntimeError(f"Unexpected result from Redshift: {row}")
        # Later phases grant schema permissions to this database user.
        log.info("Redshift Data API OK. Connected as database user %s", db_user)
        return {"statement_id": statement_id, "db_user": db_user}

    @task
    def bedrock_converse() -> dict[str, str | int]:
        import boto3
        from botocore.config import Config

        model_id = obs_setting("bedrock_model_id")
        client = boto3.client(
            "bedrock-runtime",
            region_name=obs_setting("aws_region"),
            config=Config(retries={"mode": "adaptive", "max_attempts": 5}, read_timeout=120),
        )
        response = client.converse(
            modelId=model_id,
            messages=[{"role": "user", "content": [{"text": "Reply with the single word OK."}]}],
            inferenceConfig={"maxTokens": 16},
        )
        text = "".join(block.get("text", "") for block in response["output"]["message"]["content"]).strip()
        usage = response.get("usage", {})
        log.info("Bedrock Converse OK. Model %s replied %r (usage: %s)", model_id, text, usage)
        return {"model_id": model_id, "reply": text, "total_tokens": usage.get("totalTokens", 0)}

    dbt_debug = BashOperator(task_id="dbt_debug", bash_command=DBT_SMOKE_COMMAND)

    redshift_data_api()
    bedrock_converse()
    dbt_debug


obs_smoke_test()
