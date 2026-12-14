"""RedshiftDataStore against a stubbed Data API client (botocore checks request shapes)."""

from __future__ import annotations

from datetime import datetime, timezone

import boto3
import pytest
from botocore.stub import ANY, Stubber

from obs_sdk.store import RedshiftDataStore, StoreError

TARGET = {"WorkgroupName": "obs-poc", "Database": "analytics"}


@pytest.fixture
def client():
    return boto3.client("redshift-data", region_name="us-east-1", aws_access_key_id="x", aws_secret_access_key="x")


def make_store(client, **kwargs) -> RedshiftDataStore:
    clock = iter(range(0, 10_000, 5))
    return RedshiftDataStore(
        workgroup="obs-poc",
        database="analytics",
        client=client,
        sleep=lambda _s: None,
        clock=lambda: next(clock),
        **kwargs,
    )


def finish(stubber: Stubber, statement_id: str, *, polls: int = 1) -> None:
    for _ in range(polls - 1):
        stubber.add_response("describe_statement", {"Id": statement_id, "Status": "STARTED"}, {"Id": statement_id})
    stubber.add_response("describe_statement", {"Id": statement_id, "Status": "FINISHED"}, {"Id": statement_id})


def test_insert_writes_all_tables_in_one_transaction_with_literal_nulls(client) -> None:
    stubber = Stubber(client)
    stubber.add_response(
        "batch_execute_statement",
        {"Id": "batch-1"},
        {
            **TARGET,
            "Sqls": [
                "insert into obs.run_events (event_id, step_id, attempt, details, event_ts, error_message) "
                "values (:p0, NULL, :p1, json_parse(:p2), :p3, '')",
                "insert into obs.run_logs (url, ok) values (:p4, :p5)",
            ],
            "Parameters": [
                {"name": "p0", "value": "e-1"},
                {"name": "p1", "value": "2"},
                {"name": "p2", "value": '{"rows":[1,2]}'},
                {"name": "p3", "value": "2026-12-01 06:00:00.000000"},
                {"name": "p4", "value": "https://example"},
                {"name": "p5", "value": "true"},
            ],
        },
    )
    finish(stubber, "batch-1", polls=3)
    with stubber:
        make_store(client).insert(
            {
                "obs.run_events": [
                    {
                        "event_id": "e-1",
                        "step_id": None,
                        "attempt": 2,
                        "details": {"rows": [1, 2]},
                        "event_ts": datetime(2026, 12, 1, 6, tzinfo=timezone.utc),
                        "error_message": "",
                    }
                ],
                "obs.run_logs": [{"url": "https://example", "ok": True}],
            }
        )
    stubber.assert_no_pending_responses()


def test_single_statement_uses_execute_statement(client) -> None:
    stubber = Stubber(client)
    stubber.add_response(
        "execute_statement",
        {"Id": "s-1"},
        {**TARGET, "Sql": "insert into obs.run_logs (url) values (:p0)", "Parameters": [{"name": "p0", "value": "u"}]},
    )
    finish(stubber, "s-1")
    with stubber:
        make_store(client).insert({"obs.run_logs": [{"url": "u"}]})


def test_large_inserts_are_split_into_chunks(client) -> None:
    stubber = Stubber(client)
    stubber.add_response("batch_execute_statement", {"Id": "b"}, {**TARGET, "Sqls": ANY, "Parameters": ANY})
    finish(stubber, "b")
    calls = []
    client.meta.events.register("provide-client-params.redshift-data.BatchExecuteStatement", lambda params, **_: calls.append(params))
    with stubber:
        make_store(client, max_rows_per_statement=2).insert({"obs.run_logs": [{"url": f"u{i}"} for i in range(5)]})
    assert len(calls[0]["Sqls"]) == 3


def test_replace_deletes_and_inserts_in_one_batch(client) -> None:
    stubber = Stubber(client)
    stubber.add_response(
        "batch_execute_statement",
        {"Id": "b-2"},
        {
            **TARGET,
            "Sqls": [
                "delete from obs.job_inventory where pipeline_id in (:p0, :p1)",
                "insert into obs.job_inventory (pipeline_id, step_id) values (:p2, :p3)",
            ],
            "Parameters": [
                {"name": "p0", "value": "a"},
                {"name": "p1", "value": "b"},
                {"name": "p2", "value": "a"},
                {"name": "p3", "value": "s1"},
            ],
        },
    )
    finish(stubber, "b-2")
    with stubber:
        make_store(client).replace("obs.job_inventory", "pipeline_id", ["a", "b"], [{"pipeline_id": "a", "step_id": "s1"}])


def test_select_follows_pagination_and_converts_fields(client) -> None:
    stubber = Stubber(client)
    stubber.add_response(
        "execute_statement",
        {"Id": "q-1"},
        {**TARGET, "Sql": "select * from obs.job_inventory where pipeline_id = :p0 and owner is null", "Parameters": [{"name": "p0", "value": "a"}]},
    )
    finish(stubber, "q-1")
    columns = [{"name": "STEP_ID"}, {"name": "step_order"}, {"name": "step_active"}, {"name": "owner"}]
    stubber.add_response(
        "get_statement_result",
        {
            "Records": [[{"stringValue": "s1"}, {"longValue": 1}, {"booleanValue": True}, {"isNull": True}]],
            "ColumnMetadata": columns,
            "NextToken": "page-2",
        },
        {"Id": "q-1"},
    )
    stubber.add_response(
        "get_statement_result",
        {"Records": [[{"stringValue": "s2"}, {"longValue": 2}, {"booleanValue": False}, {"isNull": True}]], "ColumnMetadata": columns},
        {"Id": "q-1", "NextToken": "page-2"},
    )
    with stubber:
        rows = make_store(client).select("obs.job_inventory", {"pipeline_id": "a", "owner": None})
    assert rows == [
        {"step_id": "s1", "step_order": 1, "step_active": True, "owner": None},
        {"step_id": "s2", "step_order": 2, "step_active": False, "owner": None},
    ]


def test_failed_statement_raises_store_error_with_redshift_message(client) -> None:
    stubber = Stubber(client)
    stubber.add_response("execute_statement", {"Id": "s-2"}, {**TARGET, "Sql": ANY, "Parameters": ANY})
    stubber.add_response(
        "describe_statement",
        {"Id": "s-2", "Status": "FAILED", "Error": "ERROR: permission denied for relation run_events"},
        {"Id": "s-2"},
    )
    with stubber, pytest.raises(StoreError, match="permission denied"):
        make_store(client).insert({"obs.run_logs": [{"url": "u"}]})


def test_timeout_cancels_the_statement(client) -> None:
    stubber = Stubber(client)
    stubber.add_response("execute_statement", {"Id": "s-3"}, {**TARGET, "Sql": ANY, "Parameters": ANY})
    # The fake clock advances 5s per reading and the timeout is 10s: two polls, then cancel.
    for _ in range(2):
        stubber.add_response("describe_statement", {"Id": "s-3", "Status": "STARTED"}, {"Id": "s-3"})
    stubber.add_response("cancel_statement", {"Status": True}, {"Id": "s-3"})
    with stubber, pytest.raises(StoreError, match="still STARTED"):
        make_store(client, timeout_seconds=10).insert({"obs.run_logs": [{"url": "u"}]})
    stubber.assert_no_pending_responses()


def test_secret_arn_is_passed_when_given(client) -> None:
    stubber = Stubber(client)
    secret = "arn:aws:secretsmanager:us-east-1:111122223333:secret:redshift!obs-poc-obsadmin-abc"
    stubber.add_response("execute_statement", {"Id": "s-4"}, {**TARGET, "SecretArn": secret, "Sql": "create schema obs"})
    finish(stubber, "s-4")
    with stubber:
        make_store(client, secret_arn=secret).execute("create schema obs")


@pytest.mark.parametrize("bad", ["obs.RunEvents", "obs.run_events; drop table x", "run_events"])
def test_rejects_unsafe_table_names(client, bad: str) -> None:
    with pytest.raises(ValueError, match="Invalid table name"):
        make_store(client).insert({bad: [{"a": 1}]})
