"""Failure triage: when a run fails or has warnings, ask the model for the likely cause.

Runs at the end of a pipeline run, whatever happened (on Airflow, as a teardown task). It reads
what the run recorded (steps, rule results, quarantined rows) and the outcome of recent runs,
and writes one row to obs.run_triage. If every step succeeded and every rule passed, it does
nothing. Like the AI rules it fails open: a problem is recorded as an ERROR row.
"""

from __future__ import annotations

import json
import logging
import uuid
from collections.abc import Sequence
from datetime import datetime, timezone
from typing import Any

from .. import tables
from ..data_quality.sql import Params
from ..run_logging import StepRef
from .bedrock import AIError, BedrockJudge
from .profiles import labelled, number
from .prompts import SYSTEM, TRIAGE_PROMPT, TRIAGE_SCHEMA
from .transcripts import TranscriptStore
from .validator import checked_findings

log = logging.getLogger(__name__)

_FAILED_STEP = {"FAILED", "UP_FOR_RETRY"}


def triage_run(
    store: Any,
    judge: BedrockJudge,
    ref: StepRef,
    *,
    transcripts: TranscriptStore | None = None,
    breakdown: Sequence[str] = (),
    history_runs: int = 7,
) -> dict[str, Any] | None:
    """Triage the pipeline run `ref` belongs to. Returns the obs.run_triage row, or None if nothing to triage."""
    facts, data = _facts(store, ref, breakdown, history_runs)
    if not facts.pop("_needs_triage"):
        log.info("Every step succeeded and every rule passed; nothing to triage")
        return None
    outcome = facts["run.outcome"]
    row: dict[str, Any] = {
        "triage_id": str(uuid.uuid4()),
        "pipeline_run_id": ref.pipeline_run_id,
        "pipeline_id": ref.pipeline_id,
        "run_id": ref.run_id,
        "step_id": ref.step_id,
        "attempt": ref.attempt or 1,
        "run_outcome": outcome,
        "model_id": judge.model_id,
        "prompt_version": TRIAGE_PROMPT.version,
        "created_at": datetime.now(timezone.utc),
    }
    sections = [("FACTS", json.dumps(facts, indent=1, default=str))]
    if data:
        sections.append(("DATA", json.dumps(data, indent=1, default=str)))
    system = f"{SYSTEM}\nThis task:\n{TRIAGE_PROMPT.instructions}"
    transcript: dict[str, Any] = {"prompt_version": TRIAGE_PROMPT.version, "model_id": judge.model_id, "facts": facts, "data": data}
    try:
        call = judge.ask(system=system, sections=sections, schema=TRIAGE_SCHEMA, schema_name="run_triage")
    except AIError as error:
        log.warning("Triage: %s", error)
        transcript["error"] = str(error)
        row.update(status="ERROR", error_message=str(error)[:4000])
    else:
        output = call.output
        kept, _ = checked_findings([{"issue": "triage", "evidence": output.get("evidence") or []}], set(facts) | set(data))
        row.update(
            status="DONE",
            category=output["category"],
            likely_cause=str(output["likely_cause"])[:4000],
            summary=str(output["summary"])[:4000],
            evidence=kept[0]["evidence"] if kept else [],
            suggested_actions=[str(a)[:500] for a in (output.get("suggested_actions") or [])[:5]],
        )
        transcript.update(request=call.request, response=call.response, latency_seconds=round(call.latency_seconds, 2))
    saved = transcripts.save(ref, "triage", transcript) if transcripts else None
    row["transcript_uri"] = saved[0] if saved else None
    store.insert({tables.RUN_TRIAGE: [row]})
    return row


def _facts(store: Any, ref: StepRef, breakdown: Sequence[str], history_runs: int) -> tuple[dict[str, Any], dict[str, Any]]:
    run = [{"name": "run", "value": ref.pipeline_run_id}]
    facts: dict[str, Any] = {"run.pipeline_id": ref.pipeline_id, "run.run_id": ref.run_id}
    data: dict[str, Any] = {}

    steps = store.query(
        f"select step_id, attempt, status, error_message, records_read, records_inserted, records_updated, records_rejected "
        f"from obs.run_stats where pipeline_run_id = cast(:run as varchar(500)) order by start_ts, attempt",
        run,
    )
    latest: dict[str, dict[str, Any]] = {}
    attempts: dict[str, int] = {}
    for row in steps:
        if row["step_id"] == ref.step_id:
            continue
        latest[row["step_id"]] = row
        attempts[row["step_id"]] = attempts.get(row["step_id"], 0) + 1
    for step_id, row in latest.items():
        facts[f"step.{step_id}.status"] = row["status"]
        facts[f"step.{step_id}.attempts"] = attempts[step_id]
        for count in ("records_read", "records_inserted", "records_updated", "records_rejected"):
            if row.get(count) is not None:
                facts[f"step.{step_id}.{count}"] = number(row[count])
        if row.get("error_message"):
            data[f"step.{step_id}.error"] = str(row["error_message"])[:800]
    params = Params()
    inventory = store.query(
        f"select step_id from {tables.JOB_INVENTORY} where pipeline_id = {params.add(ref.pipeline_id)} "
        "and step_active and step_type <> 'dbt_model' order by step_order",
        params.items,
    )
    not_run = [r["step_id"] for r in inventory if r["step_id"] not in latest and r["step_id"] != ref.step_id]
    facts["steps_not_run"] = ", ".join(not_run) or "none"
    failed_steps = [s for s, r in latest.items() if r["status"] in _FAILED_STEP]
    facts["run.outcome"] = "FAILED" if failed_steps else "SUCCEEDED_WITH_WARNINGS"

    results = store.query(
        f"select rule_id, step_id, rule_type, severity, status, message, observed_value, expected_value, rows_failed, "
        f"rows_quarantined, ai_summary from {tables.DQ_STATS} where pipeline_run_id = cast(:run as varchar(500)) order by evaluated_at",
        run,
    )
    latest_results = {r["rule_id"]: r for r in results}
    not_passed = {k: r for k, r in latest_results.items() if r["status"] != "PASS"}
    facts["rules.evaluated"] = len(latest_results)
    facts["rules.not_passed"] = len(not_passed)
    for rule_id, r in not_passed.items():
        key = f"rule.{rule_id}"
        facts[f"{key}.status"] = r["status"]
        facts[f"{key}.step"] = r["step_id"]
        facts[f"{key}.type"] = r["rule_type"]
        facts[f"{key}.severity"] = r["severity"]
        facts[f"{key}.message"] = (r.get("message") or "")[:500]
        for column in ("observed_value", "expected_value", "rows_failed", "rows_quarantined"):
            if r.get(column) is not None:
                facts[f"{key}.{column}"] = number(r[column])
        if r.get("ai_summary"):
            facts[f"{key}.ai_summary"] = r["ai_summary"][:500]
    facts["_needs_triage"] = bool(failed_steps or not_passed)

    latest_attempt = (
        f"pipeline_run_id = cast(:run as varchar(500)) and attempt = "
        f"(select max(attempt) from {tables.BAD_RECORDS} where pipeline_run_id = cast(:run as varchar(500)))"
    )
    total = store.query(f"select count(*) as n from {tables.BAD_RECORDS} where {latest_attempt}", run)[0]["n"]
    facts["bad_records.rows"] = number(total) or 0
    if facts["bad_records.rows"]:
        for column in breakdown:
            value = f"json_extract_path_text(json_serialize(record), '{column}')"
            rows = store.query(
                f"select {value} as v, count(*) as n from {tables.BAD_RECORDS} where {latest_attempt} group by 1 order by 2 desc limit 20",
                run,
            )
            for r in rows:
                facts[f"bad_records.by_{column}.{labelled(r['v'] or None, column, data)}"] = number(r["n"])

    params = Params()
    history = store.query(
        f"select pipeline_run_id, status, start_ts, error_message from obs.pipeline_run_stats "
        f"where pipeline_id = {params.add(ref.pipeline_id)} and pipeline_run_id <> {params.add(ref.pipeline_run_id)} "
        f"order by start_ts desc limit {int(history_runs)}",
        params.items,
    )
    for i, r in enumerate(history, 1):
        facts[f"history.run_{i}.status"] = r["status"]
        facts[f"history.run_{i}.started"] = str(r["start_ts"])[:19]
        if r.get("error_message"):
            data[f"history.run_{i}.error"] = str(r["error_message"])[:300]
    return facts, data
