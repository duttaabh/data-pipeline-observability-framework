"""Run events and log links, as written to obs.run_events and obs.run_logs.

Events are insert-only. The obs.run_stats view turns a step attempt's events into one row:
STARTED gives the start time, the last terminal event (SUCCESS, FAILED, UP_FOR_RETRY,
SKIPPED) gives the status and end time, and METRICS events add up the record counts.
Pipeline-level events have no step_id.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import StrEnum
from typing import Any

MAX_ERROR_LENGTH = 4000


class EventType(StrEnum):
    STARTED = "STARTED"
    METRICS = "METRICS"
    SUCCESS = "SUCCESS"
    FAILED = "FAILED"
    UP_FOR_RETRY = "UP_FOR_RETRY"
    SKIPPED = "SKIPPED"


class LogType(StrEnum):
    AIRFLOW_UI = "airflow_ui"
    CLOUDWATCH = "cloudwatch"
    DBT_LOG = "dbt_log"
    DBT_ARTIFACTS = "dbt_artifacts"


@dataclass(frozen=True)
class StepRef:
    """Identifies a pipeline run, or one attempt of a step in it when step_id is set.

    map_index identifies one instance of a mapped Airflow task (None for unmapped tasks).
    """

    pipeline_id: str
    run_id: str
    step_id: str | None = None
    attempt: int | None = None
    logical_date: datetime | None = None
    map_index: int | None = None

    @property
    def pipeline_run_id(self) -> str:
        return f"{self.pipeline_id}/{self.run_id}"


@dataclass(frozen=True)
class RunEvent:
    ref: StepRef
    event_type: EventType
    event_ts: datetime = field(default_factory=lambda: datetime.now(timezone.utc))
    records_read: int | None = None
    records_inserted: int | None = None
    records_updated: int | None = None
    records_rejected: int | None = None
    error_message: str | None = None
    details: dict[str, Any] | None = None
    parent_step_id: str | None = None
    event_id: str = field(default_factory=lambda: str(uuid.uuid4()))

    def to_row(self) -> dict[str, Any]:
        return {
            "event_id": self.event_id,
            "pipeline_run_id": self.ref.pipeline_run_id,
            "pipeline_id": self.ref.pipeline_id,
            "run_id": self.ref.run_id,
            "step_id": self.ref.step_id,
            "attempt": self.ref.attempt,
            "map_index": self.ref.map_index,
            "parent_step_id": self.parent_step_id,
            "event_type": str(self.event_type),
            "event_ts": self.event_ts,
            "logical_date": self.ref.logical_date,
            "records_read": self.records_read,
            "records_inserted": self.records_inserted,
            "records_updated": self.records_updated,
            "records_rejected": self.records_rejected,
            "error_message": _truncate(self.error_message),
            "details": self.details,
        }


@dataclass(frozen=True)
class LogLink:
    ref: StepRef
    log_type: LogType
    url: str
    created_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))

    def to_row(self) -> dict[str, Any]:
        return {
            "pipeline_run_id": self.ref.pipeline_run_id,
            "pipeline_id": self.ref.pipeline_id,
            "step_id": self.ref.step_id,
            "attempt": self.ref.attempt,
            "map_index": self.ref.map_index,
            "log_type": str(self.log_type),
            "url": self.url,
            "created_at": self.created_at,
        }


def _truncate(message: str | None) -> str | None:
    if message is None:
        return None
    message = message.strip()
    return message if len(message) <= MAX_ERROR_LENGTH else message[: MAX_ERROR_LENGTH - 3] + "..."
