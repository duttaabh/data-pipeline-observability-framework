"""Helpers the customer DAGs' tasks share (the same as orders_pipeline's)."""

from __future__ import annotations

import os
from typing import Any

from airflow.sdk import get_current_context

from obs_sdk.ai import BedrockJudge, TranscriptStore
from obs_sdk.data_quality import DataQualityError, RuleEngine, raise_if_blocking
from obs_sdk.integrations.airflow import fail_task, step_ref
from orders_lib.pipeline import Settings, StepOutcome


def pipeline_run_id() -> str:
    context = get_current_context()
    return f"{context['dag'].dag_id}/{context['run_id']}"


def rule_engine(settings: Settings, run_values: dict[str, Any]) -> RuleEngine:
    """Data quality rules of the current task, with the run's date for rule SQL."""
    return RuleEngine(settings.store(), step_ref(get_current_context()), run_values=run_values)


def judge(settings: Settings) -> BedrockJudge:
    return BedrockJudge(os.environ["AIRFLOW__OBS__BEDROCK_MODEL_ID"], settings.region)


def transcripts(settings: Settings) -> TranscriptStore | None:
    bucket = os.environ.get("AIRFLOW__OBS__ARTIFACTS_BUCKET", "").strip()
    return TranscriptStore(bucket, settings.region) if bucket else None


def fail_if_blocked(outcome: StepOutcome) -> dict:
    """Fail the task, without retries, if a blocking rule failed. Returns a status per rule."""
    summary = {r.rule.rule_id: r.status for r in outcome.results}
    try:
        raise_if_blocking(outcome.results)
    except DataQualityError as error:
        fail_task(error)
    return summary
