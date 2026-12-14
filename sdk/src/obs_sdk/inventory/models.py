"""Inventory data model. One Pipeline maps a DAG (technical ID) to business names for it and its tasks."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Any

STEP_TYPES = frozenset({"python", "sql", "bash", "dbt", "dbt_model", "ai", "sensor", "other"})
CRITICALITY_LEVELS = frozenset({"low", "medium", "high", "critical"})


@dataclass(frozen=True)
class Step:
    step_id: str
    business_name: str
    order: int
    type: str
    description: str | None = None
    target_table: str | None = None
    # Plain-language definition of what the step must produce; used by the AI validator (Phase 5).
    business_definition: str | None = None
    active: bool = True


@dataclass(frozen=True)
class Pipeline:
    pipeline_id: str
    business_name: str
    steps: tuple[Step, ...]
    description: str | None = None
    owner: str | None = None
    domain: str | None = None
    schedule: str | None = None
    sla_minutes: int | None = None
    criticality: str | None = None
    active: bool = True

    def to_rows(self, loaded_at: datetime) -> list[dict[str, Any]]:
        """One obs.job_inventory row per step, with the pipeline's attributes repeated on each."""
        return [
            {
                "pipeline_id": self.pipeline_id,
                "step_id": step.step_id,
                "pipeline_business_name": self.business_name,
                "pipeline_description": self.description,
                "owner": self.owner,
                "domain": self.domain,
                "schedule": self.schedule,
                "sla_minutes": self.sla_minutes,
                "criticality": self.criticality,
                "pipeline_active": self.active,
                "step_business_name": step.business_name,
                "step_description": step.description,
                "step_order": step.order,
                "step_type": step.type,
                "target_table": step.target_table,
                "business_definition": step.business_definition,
                "step_active": step.active,
                "loaded_at": loaded_at,
            }
            for step in self.steps
        ]
