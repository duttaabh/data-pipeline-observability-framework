"""Load job inventory YAML files, validate them, and sync them to obs.job_inventory.

One file per pipeline, named <pipeline id>.yml:

    pipeline:
      id: orders_pipeline              # Airflow dag_id
      business_name: Daily Orders to Revenue
      owner: data-platform             # optional fields: description, owner, domain,
      sla_minutes: 60                  #   schedule, sla_minutes, criticality, active
    steps:
      - id: read_from_source           # Airflow task_id (task groups: "group.task")
        business_name: Ingest orders from source
        type: python                   # see STEP_TYPES
        # optional: description, target_table, business_definition, order, active

Steps are ordered as listed unless "order" is given.
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping, Sequence
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import yaml

from .. import tables
from ..store.base import ObsStore
from .models import CRITICALITY_LEVELS, STEP_TYPES, Pipeline, Step

# Airflow allows letters, digits, dashes, dots and underscores in dag_id and task_id.
_ID = re.compile(r"^[A-Za-z0-9_.-]{1,250}$")
_PIPELINE_KEYS = {
    "id",
    "business_name",
    "description",
    "owner",
    "domain",
    "schedule",
    "sla_minutes",
    "criticality",
    "active",
}
_STEP_KEYS = {"id", "business_name", "description", "type", "target_table", "business_definition", "order", "active"}


class InventoryError(ValueError):
    """The inventory YAML is invalid. The message lists every problem found."""


class _Errors:
    def __init__(self, source: str) -> None:
        self.source = source
        self.items: list[str] = []

    def add(self, where: str, message: str) -> None:
        self.items.append(f"{where}: {message}")

    def raise_if_any(self) -> None:
        if self.items:
            raise InventoryError(f"Invalid inventory in {self.source}:\n  - " + "\n  - ".join(self.items))


def parse_pipeline(data: Any, *, source: str = "<inventory>") -> Pipeline:
    errors = _Errors(source)
    if not isinstance(data, Mapping):
        errors.add("file", "must be a mapping with 'pipeline' and 'steps'")
        errors.raise_if_any()

    unknown_top = set(data) - {"pipeline", "steps"}
    if unknown_top:
        errors.add("file", f"unknown keys {sorted(unknown_top)}")

    pipeline = data.get("pipeline")
    if not isinstance(pipeline, Mapping):
        errors.add("pipeline", "is required and must be a mapping")
        errors.raise_if_any()
    _check_keys(pipeline, _PIPELINE_KEYS, "pipeline", errors)
    pipeline_id = _required_id(pipeline, "pipeline.id", errors)
    business_name = _required_text(pipeline, "business_name", "pipeline.business_name", errors)
    sla_minutes = _optional_positive_int(pipeline, "sla_minutes", "pipeline.sla_minutes", errors)
    criticality = _optional_text(pipeline, "criticality", "pipeline.criticality", errors)
    if criticality is not None and criticality not in CRITICALITY_LEVELS:
        errors.add("pipeline.criticality", f"must be one of {sorted(CRITICALITY_LEVELS)}")
    pipeline_fields = {
        key: _optional_text(pipeline, key, f"pipeline.{key}", errors)
        for key in ("description", "owner", "domain", "schedule")
    }
    pipeline_active = _optional_bool(pipeline, "active", "pipeline.active", errors)

    raw_steps = data.get("steps")
    if not isinstance(raw_steps, list) or not raw_steps:
        errors.add("steps", "is required and must be a non-empty list")
        errors.raise_if_any()

    steps: list[Step] = []
    seen_ids: set[str] = set()
    for position, raw in enumerate(raw_steps, start=1):
        where = f"steps[{position - 1}]"
        if not isinstance(raw, Mapping):
            errors.add(where, "must be a mapping")
            continue
        _check_keys(raw, _STEP_KEYS, where, errors)
        step_id = _required_id(raw, f"{where}.id", errors)
        if step_id in seen_ids:
            errors.add(f"{where}.id", f"duplicate step id {step_id!r}")
        seen_ids.add(step_id)
        step_type = _required_text(raw, "type", f"{where}.type", errors)
        if step_type and step_type not in STEP_TYPES:
            errors.add(f"{where}.type", f"must be one of {sorted(STEP_TYPES)}")
        order = _optional_positive_int(raw, "order", f"{where}.order", errors)
        steps.append(
            Step(
                step_id=step_id,
                business_name=_required_text(raw, "business_name", f"{where}.business_name", errors),
                order=order if order is not None else position,
                type=step_type,
                description=_optional_text(raw, "description", f"{where}.description", errors),
                target_table=_optional_text(raw, "target_table", f"{where}.target_table", errors),
                business_definition=_optional_text(raw, "business_definition", f"{where}.business_definition", errors),
                active=_optional_bool(raw, "active", f"{where}.active", errors),
            )
        )

    orders = [step.order for step in steps]
    if len(set(orders)) != len(orders):
        errors.add("steps", "two steps have the same order")

    errors.raise_if_any()
    return Pipeline(
        pipeline_id=pipeline_id,
        business_name=business_name,
        steps=tuple(steps),
        sla_minutes=sla_minutes,
        criticality=criticality,
        active=pipeline_active,
        **pipeline_fields,
    )


def load_inventory_file(path: str | Path) -> Pipeline:
    path = Path(path)
    with path.open(encoding="utf-8") as handle:
        pipeline = parse_pipeline(yaml.safe_load(handle), source=str(path))
    if pipeline.pipeline_id != path.stem:
        raise InventoryError(
            f"Invalid inventory in {path}:\n  - pipeline.id {pipeline.pipeline_id!r} must match the file name {path.stem!r}"
        )
    return pipeline


def load_inventory_dir(directory: str | Path) -> list[Pipeline]:
    directory = Path(directory)
    files = sorted([*directory.glob("*.yml"), *directory.glob("*.yaml")])
    if not files:
        raise InventoryError(f"No inventory files (*.yml) found in {directory}")
    pipelines = [load_inventory_file(path) for path in files]
    _check_unique(pipeline.pipeline_id for pipeline in pipelines)
    return pipelines


def sync_inventory(store: ObsStore, pipelines: Sequence[Pipeline], *, loaded_at: datetime | None = None) -> int:
    """Replace each pipeline's rows in obs.job_inventory in one transaction.

    Steps removed from a file disappear from the table. Pipelines not in `pipelines` are left alone.
    Returns the number of rows written.
    """
    if not pipelines:
        return 0
    _check_unique(pipeline.pipeline_id for pipeline in pipelines)
    loaded_at = loaded_at or datetime.now(timezone.utc)
    rows = [row for pipeline in pipelines for row in pipeline.to_rows(loaded_at)]
    store.replace(tables.JOB_INVENTORY, "pipeline_id", [p.pipeline_id for p in pipelines], rows)
    return len(rows)


def _check_unique(pipeline_ids: Iterable[str]) -> None:
    seen: set[str] = set()
    for pipeline_id in pipeline_ids:
        if pipeline_id in seen:
            raise InventoryError(f"Pipeline {pipeline_id!r} is defined more than once")
        seen.add(pipeline_id)


def _check_keys(data: Mapping[str, Any], allowed: set[str], where: str, errors: _Errors) -> None:
    unknown = set(data) - allowed
    if unknown:
        errors.add(where, f"unknown keys {sorted(unknown)} (allowed: {sorted(allowed)})")


def _required_id(data: Mapping[str, Any], where: str, errors: _Errors) -> str:
    value = data.get("id")
    if not isinstance(value, str) or not _ID.match(value):
        errors.add(where, "is required: letters, digits, '_', '-', '.' only, up to 250 characters")
        return str(value)
    return value


def _required_text(data: Mapping[str, Any], key: str, where: str, errors: _Errors) -> str:
    value = data.get(key)
    if not isinstance(value, str) or not value.strip():
        errors.add(where, "is required and must be non-empty text")
        return ""
    return value.strip()


def _optional_text(data: Mapping[str, Any], key: str, where: str, errors: _Errors) -> str | None:
    value = data.get(key)
    if value is None:
        return None
    if not isinstance(value, str):
        errors.add(where, "must be text")
        return None
    return value.strip() or None


def _optional_positive_int(data: Mapping[str, Any], key: str, where: str, errors: _Errors) -> int | None:
    value = data.get(key)
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        errors.add(where, "must be a positive whole number")
        return None
    return value


def _optional_bool(data: Mapping[str, Any], key: str, where: str, errors: _Errors) -> bool:
    value = data.get(key, True)
    if not isinstance(value, bool):
        errors.add(where, "must be true or false")
        return True
    return value
