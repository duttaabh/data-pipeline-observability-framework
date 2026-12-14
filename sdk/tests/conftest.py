from __future__ import annotations

from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest

from obs_sdk.integrations import airflow as obs_airflow
from obs_sdk.run_logging import RunLogger
from obs_sdk.settings import ObsSettings
from obs_sdk.testing import DuckDBStore

REPO_ROOT = Path(__file__).resolve().parents[2]
SQL_DIR = REPO_ROOT / "sql"
T0 = datetime(2026, 12, 1, 6, 0, 0, tzinfo=timezone.utc)

SETTINGS = ObsSettings(
    region="us-east-1",
    redshift_workgroup="obs-poc",
    redshift_database="analytics",
    mwaa_environment_name="obs-poc",
    airflow_base_url="https://abc123.c1.us-east-1.airflow.amazonaws.com",
)


@pytest.fixture
def duckdb_store() -> DuckDBStore:
    return DuckDBStore(SQL_DIR)


@pytest.fixture
def configured(duckdb_store):
    """Route the Airflow callbacks to a DuckDB store with the obs tables and views."""
    obs_airflow.configure(RunLogger(duckdb_store), SETTINGS)
    yield duckdb_store
    obs_airflow.reset()


def task_context(
    task_id: str,
    *,
    try_number: int = 1,
    dag_id: str = "orders_pipeline",
    run_id: str = "scheduled__2026-12-01T06:00:00+00:00",
    start: datetime = T0,
    exception: BaseException | str | None = None,
    params: dict | None = None,
) -> dict:
    ti = SimpleNamespace(
        dag_id=dag_id, task_id=task_id, run_id=run_id, try_number=try_number, map_index=-1, start_date=start
    )
    context = {"ti": ti, "dag_run": SimpleNamespace(dag_id=dag_id, run_id=run_id, logical_date=T0)}
    if exception is not None:
        context["exception"] = exception
    if params is not None:
        context["params"] = params
    return context


def dag_context(*, dag_id: str = "orders_pipeline", run_id: str = "scheduled__2026-12-01T06:00:00+00:00", reason=None):
    context = {"dag": SimpleNamespace(dag_id=dag_id), "run_id": run_id, "reason": reason}
    return context


def minutes(n: float) -> timedelta:
    return timedelta(minutes=n)
