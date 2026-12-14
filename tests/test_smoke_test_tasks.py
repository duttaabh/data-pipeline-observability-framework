"""Run the smoke-test task functions against stubbed AWS clients.

botocore's Stubber checks request parameters against the real service models, so these
tests catch wrong API parameters and response parsing before a deploy.
"""

from __future__ import annotations

import boto3
import pytest
from botocore.stub import Stubber

ENV = {
    "AIRFLOW__OBS__AWS_REGION": "us-east-1",
    "AIRFLOW__OBS__REDSHIFT_WORKGROUP": "obs-poc",
    "AIRFLOW__OBS__REDSHIFT_DATABASE": "analytics",
    "AIRFLOW__OBS__BEDROCK_MODEL_ID": "us.anthropic.claude-sonnet-5-5",
}


@pytest.fixture
def smoke_dag(dag_bag, monkeypatch):
    for key, value in ENV.items():
        monkeypatch.setenv(key, value)
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "testing")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "testing")
    return dag_bag.dags["obs_smoke_test"]


def _stub_client(monkeypatch, service: str) -> Stubber:
    client = boto3.client(service, region_name="us-east-1")
    stubber = Stubber(client)
    real_client = boto3.client

    def fake_client(name, *args, **kwargs):
        return client if name == service else real_client(name, *args, **kwargs)

    monkeypatch.setattr(boto3, "client", fake_client)
    return stubber


def test_redshift_data_api_task(smoke_dag, monkeypatch) -> None:
    monkeypatch.setattr("time.sleep", lambda _seconds: None)
    stubber = _stub_client(monkeypatch, "redshift-data")
    stubber.add_response(
        "execute_statement",
        {"Id": "stmt-1"},
        {"WorkgroupName": "obs-poc", "Database": "analytics", "Sql": "select 1 as ok, current_user as db_user"},
    )
    stubber.add_response("describe_statement", {"Id": "stmt-1", "Status": "STARTED"}, {"Id": "stmt-1"})
    stubber.add_response("describe_statement", {"Id": "stmt-1", "Status": "FINISHED"}, {"Id": "stmt-1"})
    stubber.add_response(
        "get_statement_result",
        {"Records": [[{"longValue": 1}, {"stringValue": "IAMR:obs-exec-role"}]], "ColumnMetadata": []},
        {"Id": "stmt-1"},
    )

    with stubber:
        result = smoke_dag.get_task("redshift_data_api").python_callable()

    assert result == {"statement_id": "stmt-1", "db_user": "IAMR:obs-exec-role"}
    stubber.assert_no_pending_responses()


def test_redshift_data_api_task_surfaces_sql_errors(smoke_dag, monkeypatch) -> None:
    monkeypatch.setattr("time.sleep", lambda _seconds: None)
    stubber = _stub_client(monkeypatch, "redshift-data")
    stubber.add_response("execute_statement", {"Id": "stmt-2"})
    stubber.add_response(
        "describe_statement", {"Id": "stmt-2", "Status": "FAILED", "Error": "permission denied"}, {"Id": "stmt-2"}
    )

    with stubber, pytest.raises(RuntimeError, match="permission denied"):
        smoke_dag.get_task("redshift_data_api").python_callable()


def test_bedrock_converse_task(smoke_dag, monkeypatch) -> None:
    stubber = _stub_client(monkeypatch, "bedrock-runtime")
    stubber.add_response(
        "converse",
        {
            "output": {"message": {"role": "assistant", "content": [{"text": "OK"}]}},
            "stopReason": "end_turn",
            "usage": {"inputTokens": 14, "outputTokens": 2, "totalTokens": 16},
            "metrics": {"latencyMs": 420},
        },
        {
            "modelId": "us.anthropic.claude-sonnet-5-5",
            "messages": [{"role": "user", "content": [{"text": "Reply with the single word OK."}]}],
            "inferenceConfig": {"maxTokens": 16},
        },
    )

    with stubber:
        result = smoke_dag.get_task("bedrock_converse").python_callable()

    assert result == {"model_id": "us.anthropic.claude-sonnet-5-5", "reply": "OK", "total_tokens": 16}


def test_dbt_command_maps_airflow_settings_to_dbt_variables(smoke_dag) -> None:
    command = smoke_dag.get_task("dbt_debug").bash_command
    for name in ("HOST", "DATABASE", "WORKGROUP"):
        assert f'export DBT_REDSHIFT_{name}="$AIRFLOW__OBS__REDSHIFT_{name}"' in command
    assert "dbt\" debug --connection" in command
    assert "{{" not in command, "bash_command is Jinja-rendered; avoid template syntax"
