"""Airflow callbacks with fake contexts, written to DuckDB and read back through the obs views."""

from __future__ import annotations

import json
import logging

import pytest
from conftest import SETTINGS, T0, dag_context, minutes, task_context

from obs_sdk.integrations import airflow as obs_airflow
from obs_sdk.inventory import parse_pipeline, sync_inventory
from obs_sdk.run_logging import RunLogger
from obs_sdk.store import MemoryStore

INVENTORY = {
    "pipeline": {"id": "orders_pipeline", "business_name": "Daily Orders to Revenue", "sla_minutes": 30},
    "steps": [
        {"id": "ingest", "business_name": "Ingest orders", "type": "python"},
        {"id": "transform", "business_name": "Cleanse orders", "type": "python"},
        {"id": "publish", "business_name": "Publish revenue", "type": "python"},
    ],
}


@pytest.fixture
def clock(monkeypatch):
    """Control the event timestamps obs_sdk generates, so durations are deterministic."""
    from obs_sdk.run_logging import events

    state = {"now": T0}

    class FrozenDatetime(events.datetime):
        @classmethod
        def now(cls, tz=None):
            return state["now"]

    monkeypatch.setattr(events, "datetime", FrozenDatetime)

    def set_minutes(n: float) -> None:
        state["now"] = T0 + minutes(n)

    return set_minutes


def test_success_retry_and_failure_show_up_in_run_stats(configured, clock) -> None:
    sync_inventory(configured, [parse_pipeline(INVENTORY)])

    obs_airflow.on_task_start(task_context("ingest", start=T0))
    clock(1)
    obs_airflow.log_metrics(task_context("ingest"), records_read=1000, records_inserted=600)
    obs_airflow.log_metrics(task_context("ingest"), records_inserted=400)
    clock(2)
    obs_airflow.on_task_success(task_context("ingest"))

    obs_airflow.on_task_start(task_context("transform", start=T0 + minutes(2)))
    clock(3)
    obs_airflow.on_task_retry(task_context("transform", exception=RuntimeError("transient network error")))
    obs_airflow.on_task_start(task_context("transform", try_number=2, start=T0 + minutes(4)))
    clock(5)
    obs_airflow.log_metrics(task_context("transform", try_number=2), records_inserted=980, records_rejected=20)
    obs_airflow.on_task_success(task_context("transform", try_number=2))

    obs_airflow.on_task_start(task_context("publish", start=T0 + minutes(5)))
    clock(6)
    obs_airflow.on_task_failure(task_context("publish", exception=ValueError("target table is locked")))
    obs_airflow.on_task_start(task_context("unplanned_task", start=T0 + minutes(6)))
    clock(7)
    obs_airflow.on_dag_failure(dag_context(reason="task_failure"))

    steps = configured.query(
        "select step_id, step_business_name, attempt, status, duration_seconds, records_read, records_inserted, "
        "records_rejected, error_message, airflow_log_url, cloudwatch_log_url, registered "
        "from obs.run_stats order by start_ts"
    )
    summary = [(s["step_id"], s["attempt"], s["status"], float(s["duration_seconds"]) if s["duration_seconds"] is not None else None) for s in steps]
    assert summary == [
        ("ingest", 1, "SUCCESS", 120.0),
        ("transform", 1, "UP_FOR_RETRY", 60.0),
        ("transform", 2, "SUCCESS", 60.0),
        ("publish", 1, "FAILED", 60.0),
        ("unplanned_task", 1, "RUNNING", None),
    ]
    ingest, retry, transform, publish, unplanned = steps
    assert (ingest["records_read"], ingest["records_inserted"]) == (1000, 1000)
    assert (transform["records_inserted"], transform["records_rejected"]) == (980, 20)
    assert ingest["step_business_name"] == "Ingest orders"
    assert retry["error_message"] == "RuntimeError: transient network error"
    assert publish["error_message"] == "ValueError: target table is locked"
    assert unplanned["registered"] is False and unplanned["step_business_name"] == "unplanned_task"
    assert transform["airflow_log_url"].endswith("/tasks/transform?try_number=2")
    assert "airflow-obs-poc-Task" in transform["cloudwatch_log_url"]

    (run,) = configured.query("select * from obs.pipeline_run_stats")
    assert run["pipeline_business_name"] == "Daily Orders to Revenue"
    assert run["status"] == "FAILED"
    assert float(run["duration_seconds"]) == 420.0
    assert run["error_message"] == "task_failure"
    assert (run["steps_expected"], run["steps_run"], run["failed_attempts"], run["retried_attempts"]) == (3, 4, 1, 1)
    assert run["sla_breached"] is False


def test_pipeline_success_and_sla_breach(configured, clock) -> None:
    sync_inventory(configured, [parse_pipeline(INVENTORY)])
    obs_airflow.on_task_start(task_context("ingest", start=T0))
    clock(45)
    obs_airflow.on_task_success(task_context("ingest"))
    obs_airflow.on_dag_success(dag_context())
    (run,) = configured.query("select status, sla_breached from obs.pipeline_run_stats")
    assert run == {"status": "SUCCESS", "sla_breached": True}


class FailingStore(MemoryStore):
    def insert(self, inserts):
        raise ConnectionError("Redshift is unreachable")


def test_callbacks_never_raise_when_the_store_fails(caplog) -> None:
    obs_airflow.configure(RunLogger(FailingStore()), SETTINGS)
    try:
        with caplog.at_level(logging.WARNING):
            obs_airflow.on_task_start(task_context("ingest"))
            obs_airflow.on_task_failure(task_context("ingest", exception="boom"))
            assert obs_airflow.log_metrics(task_context("ingest"), records_inserted=1) is False
        assert "could not record STARTED event" in caplog.text
    finally:
        obs_airflow.reset()


def test_callbacks_never_raise_on_a_malformed_context(caplog) -> None:
    obs_airflow.configure(RunLogger(MemoryStore()), SETTINGS)
    try:
        with caplog.at_level(logging.WARNING):
            obs_airflow.on_task_success({})
            obs_airflow.on_dag_success({})
        assert "could not build the success event" in caplog.text
        assert "could not build the DAG success event" in caplog.text
    finally:
        obs_airflow.reset()


def test_logging_is_disabled_without_settings(monkeypatch, caplog) -> None:
    for key in ("AIRFLOW__OBS__AWS_REGION", "AIRFLOW__OBS__REDSHIFT_WORKGROUP", "AIRFLOW__OBS__REDSHIFT_DATABASE"):
        monkeypatch.delenv(key, raising=False)
    obs_airflow.reset()
    try:
        with caplog.at_level(logging.WARNING):
            obs_airflow.on_task_start(task_context("ingest"))
        assert "run logging is disabled" in caplog.text
    finally:
        obs_airflow.reset()


@pytest.mark.parametrize("bad", [-1, 1.5, True, "10"])
def test_log_metrics_rejects_invalid_counts(bad, caplog) -> None:
    store = MemoryStore()
    obs_airflow.configure(RunLogger(store), SETTINGS)
    try:
        assert obs_airflow.log_metrics(task_context("ingest"), records_inserted=bad) is False
        assert store.tables["obs.run_events"] == []
    finally:
        obs_airflow.reset()


def test_links_are_skipped_when_not_configured() -> None:
    store = MemoryStore()
    obs_airflow.configure(RunLogger(store), None)
    try:
        obs_airflow.on_task_start(task_context("ingest"))
        assert len(store.tables["obs.run_events"]) == 1
        assert store.tables["obs.run_logs"] == []
    finally:
        obs_airflow.reset()


def test_start_events_record_the_run_params_and_business_date(configured) -> None:
    obs_airflow.on_task_start(task_context("ingest", params={"order_date": "2026-12-18", "defects": {"x": 1}, "flag": True}))
    (row,) = configured.query("select json_serialize(details) as d from obs.run_events where event_type = 'STARTED'")
    details = json.loads(row["d"])
    assert details == {"params": {"order_date": "2026-12-18", "defects": '{"x": 1}', "flag": True}, "run_date": "2026-12-18"}


@pytest.mark.parametrize(
    ("params", "expected"),
    [
        ({"run_date": "2026-01-02", "order_date": "2026-01-03"}, "2026-01-02"),
        ({"order_date": "not a date"}, "2026-12-01"),
        (None, "2026-12-01"),
    ],
)
def test_run_date_prefers_params_then_the_logical_date(params, expected) -> None:
    assert obs_airflow.run_details(params, T0)["run_date"] == expected
