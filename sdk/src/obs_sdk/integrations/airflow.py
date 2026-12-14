"""Airflow integration: callbacks that log every task attempt, and log_metrics() for record counts.

Usage in a DAG file:

    from obs_sdk.integrations.airflow import dag_callbacks, log_metrics, task_callbacks

    @dag(dag_id="orders_pipeline", default_args={**task_callbacks(), "retries": 1}, **dag_callbacks())
    def orders_pipeline():
        @task
        def load():
            ...
            log_metrics(records_inserted=980, records_rejected=20)

Task callbacks run in the worker for every attempt: start, success, failure, retry, skip.
DAG callbacks run when the run finishes and record the pipeline-level status.
Every callback is fail-open: a logging problem writes a warning and never fails the task.

pipeline_id is the dag_id and step_id is the task_id; the obs views join them to
obs.job_inventory for business names.
"""

from __future__ import annotations

import json
import logging
import re
import threading
from collections.abc import Callable, Mapping
from datetime import datetime, timezone
from typing import Any

from ..run_logging import EventType, LogLink, LogType, RunEvent, RunLogger, StepRef
from ..run_logging.links import airflow_task_log_url, cloudwatch_log_stream_url, task_log_stream_name
from ..settings import ObsSettings, SettingsError
from ..store.redshift_data import RedshiftDataStore

log = logging.getLogger(__name__)

Callback = Callable[[Mapping[str, Any]], None]
# Params that hold a run's business date, in order of preference (see run_details).
RUN_DATE_PARAMS = ("run_date", "business_date", "order_date")
_ISO_DATE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_MAX_PARAMS = 30
_MAX_PARAM_CHARS = 500

_lock = threading.Lock()
_runtime: tuple[RunLogger, ObsSettings | None] | None = None


class _NullStore:
    """Used when settings are missing: nothing is written."""

    def insert(self, inserts: Any) -> None:
        return None


def configure(logger: RunLogger, settings: ObsSettings | None = None) -> None:
    """Use a specific logger and settings (tests, local runs). Call reset() to undo."""
    global _runtime
    with _lock:
        _runtime = (logger, settings)


def reset() -> None:
    global _runtime
    with _lock:
        _runtime = None


def _get_runtime() -> tuple[RunLogger, ObsSettings | None]:
    global _runtime
    with _lock:
        if _runtime is None:
            try:
                settings = ObsSettings.from_env()
                _runtime = (RunLogger(RedshiftDataStore.from_settings(settings)), settings)
            except SettingsError as error:
                log.warning("obs_sdk: run logging is disabled (%s)", error)
                _runtime = (RunLogger(_NullStore()), None)  # type: ignore[arg-type]
        return _runtime


# Public API -----------------------------------------------------------------------------


def task_callbacks() -> dict[str, Callback]:
    """Callbacks for a DAG's default_args, so every task attempt is logged."""
    return {
        "on_execute_callback": on_task_start,
        "on_success_callback": on_task_success,
        "on_failure_callback": on_task_failure,
        "on_retry_callback": on_task_retry,
        "on_skipped_callback": on_task_skipped,
    }


def dag_callbacks() -> dict[str, Callback]:
    """Callbacks for the DAG itself, so each run's final status is logged."""
    return {"on_success_callback": on_dag_success, "on_failure_callback": on_dag_failure}


def log_metrics(
    context: Mapping[str, Any] | None = None,
    *,
    records_read: int | None = None,
    records_inserted: int | None = None,
    records_updated: int | None = None,
    records_rejected: int | None = None,
    details: dict[str, Any] | None = None,
) -> bool:
    """Record counts for the current task attempt. Counts from several calls are added up."""
    try:
        context = context if context is not None else _current_context()
        event = RunEvent(
            ref=_step_ref(context),
            event_type=EventType.METRICS,
            records_read=_count(records_read),
            records_inserted=_count(records_inserted),
            records_updated=_count(records_updated),
            records_rejected=_count(records_rejected),
            details=details,
        )
    except Exception:
        log.warning("obs_sdk: could not build a metrics event; the task continues", exc_info=True)
        return False
    logger, _ = _get_runtime()
    return logger.record(event)


# Task callbacks -------------------------------------------------------------------------


def on_task_start(context: Mapping[str, Any]) -> None:
    def build() -> tuple[RunEvent, list[LogLink]]:
        ref = _step_ref(context)
        ti = context["ti"]
        _, settings = _get_runtime()
        started = getattr(ti, "start_date", None) or datetime.now(timezone.utc)
        details = run_details(context.get("params"), ref.logical_date)
        return RunEvent(ref, EventType.STARTED, event_ts=started, details=details or None), _log_links(ti, ref, settings)

    _record(build, "start")


def on_task_success(context: Mapping[str, Any]) -> None:
    _record(lambda: (RunEvent(_step_ref(context), EventType.SUCCESS), []), "success")


def on_task_failure(context: Mapping[str, Any]) -> None:
    _record(
        lambda: (RunEvent(_step_ref(context), EventType.FAILED, error_message=_error_text(context)), []),
        "failure",
    )


def on_task_retry(context: Mapping[str, Any]) -> None:
    _record(
        lambda: (RunEvent(_step_ref(context), EventType.UP_FOR_RETRY, error_message=_error_text(context)), []),
        "retry",
    )


def on_task_skipped(context: Mapping[str, Any]) -> None:
    _record(lambda: (RunEvent(_step_ref(context), EventType.SKIPPED), []), "skip")


# DAG callbacks --------------------------------------------------------------------------


def on_dag_success(context: Mapping[str, Any]) -> None:
    _record(lambda: (RunEvent(_pipeline_ref(context), EventType.SUCCESS), []), "DAG success")


def on_dag_failure(context: Mapping[str, Any]) -> None:
    def build() -> tuple[RunEvent, list[LogLink]]:
        reason = context.get("reason")
        return RunEvent(_pipeline_ref(context), EventType.FAILED, error_message=str(reason) if reason else None), []

    _record(build, "DAG failure")


# Helpers --------------------------------------------------------------------------------


def _record(build: Callable[[], tuple[RunEvent, list[LogLink]]], what: str) -> None:
    try:
        event, links = build()
    except Exception:
        log.warning("obs_sdk: could not build the %s event; the task continues", what, exc_info=True)
        return
    logger, _ = _get_runtime()
    logger.record(event, links)


def _current_context() -> Mapping[str, Any]:
    from airflow.sdk import get_current_context

    return get_current_context()


def run_details(params: Mapping[str, Any] | None, logical_date: datetime | None = None) -> dict[str, Any]:
    """The run's parameters and business date, recorded with each attempt's STARTED event.

    The business date ("run_date") is the first of the run_date, business_date or order_date
    params that is a YYYY-MM-DD date, else the logical date. The dashboard views show it, so a
    run can be found by the day of data it processed.
    """
    details: dict[str, Any] = {}
    simple: dict[str, Any] = {}
    for key in list(params or {})[:_MAX_PARAMS]:
        value = (params or {})[key]
        if isinstance(value, (bool, int, float)) or value is None:
            simple[str(key)[:100]] = value
        elif isinstance(value, str):
            simple[str(key)[:100]] = value[:_MAX_PARAM_CHARS]
        else:
            simple[str(key)[:100]] = json.dumps(value, default=str)[:_MAX_PARAM_CHARS]
    if simple:
        details["params"] = simple
    for key in RUN_DATE_PARAMS:
        value = simple.get(key)
        if isinstance(value, str) and _ISO_DATE.match(value):
            details["run_date"] = value
            break
    else:
        if logical_date is not None:
            details["run_date"] = logical_date.date().isoformat()
    return details


def step_ref(context: Mapping[str, Any]) -> StepRef:
    """The StepRef of the task attempt a context belongs to."""
    ti = context["ti"]
    map_index = getattr(ti, "map_index", None)
    return StepRef(
        pipeline_id=ti.dag_id,
        run_id=ti.run_id,
        step_id=ti.task_id,
        attempt=int(ti.try_number),
        logical_date=_logical_date(context),
        map_index=map_index if isinstance(map_index, int) and map_index >= 0 else None,
    )


_step_ref = step_ref


def task_log_links(context: Mapping[str, Any]) -> list[tuple[str, str]]:
    """(log_type, url) pairs for the current task attempt's logs, e.g. to link data quality results."""
    try:
        ref = step_ref(context)
        return [(str(link.log_type), link.url) for link in _log_links(context["ti"], ref, current_settings())]
    except Exception:
        log.warning("obs_sdk: could not build task log links", exc_info=True)
        return []


def fail_task(error: BaseException) -> None:
    """Fail the task without retries (for data quality failures: retrying won't change the data)."""
    from airflow.sdk.exceptions import AirflowFailException

    raise AirflowFailException(str(error)) from error


def current_logger() -> RunLogger:
    """The run logger the callbacks use (configured from AIRFLOW__OBS__* settings)."""
    return _get_runtime()[0]


def current_settings() -> ObsSettings | None:
    """The settings the callbacks use, or None if they're missing."""
    return _get_runtime()[1]


def _pipeline_ref(context: Mapping[str, Any]) -> StepRef:
    dag_run = context.get("dag_run")
    dag = context.get("dag")
    pipeline_id = getattr(dag, "dag_id", None) or getattr(dag_run, "dag_id", None)
    run_id = context.get("run_id") or getattr(dag_run, "run_id", None)
    if not pipeline_id or not run_id:
        raise ValueError("DAG callback context has no dag_id or run_id")
    return StepRef(pipeline_id=pipeline_id, run_id=run_id, logical_date=_logical_date(context))


def _logical_date(context: Mapping[str, Any]) -> datetime | None:
    # Manually triggered runs can have no logical date in Airflow 3.
    value = getattr(context.get("dag_run"), "logical_date", None)
    return value if isinstance(value, datetime) else None


def _log_links(ti: Any, ref: StepRef, settings: ObsSettings | None) -> list[LogLink]:
    if settings is None:
        return []
    map_index = getattr(ti, "map_index", None)
    links = []
    if settings.airflow_base_url:
        url = airflow_task_log_url(
            settings.airflow_base_url,
            dag_id=ref.pipeline_id,
            run_id=ref.run_id,
            task_id=ref.step_id or "",
            try_number=ref.attempt or 1,
            map_index=map_index,
        )
        links.append(LogLink(ref, LogType.AIRFLOW_UI, url))
    if settings.task_log_group:
        stream = task_log_stream_name(
            dag_id=ref.pipeline_id,
            run_id=ref.run_id,
            task_id=ref.step_id or "",
            try_number=ref.attempt or 1,
            map_index=map_index,
        )
        links.append(LogLink(ref, LogType.CLOUDWATCH, cloudwatch_log_stream_url(settings.region, settings.task_log_group, stream)))
    return links


def _error_text(context: Mapping[str, Any]) -> str | None:
    error = context.get("exception")
    if error is None:
        return None
    if isinstance(error, BaseException):
        return f"{type(error).__name__}: {error}"
    return str(error)


def _count(value: int | None) -> int | None:
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise ValueError(f"Record counts must be non-negative integers, got {value!r}")
    return value
