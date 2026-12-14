"""Run dbt from an Airflow task and record what it did.

run_dbt():
1. Copies the (read-only) dbt project to a temporary directory, because dbt writes target/ and logs/.
2. Runs dbt, streaming its output into the task log.
3. Records each model, seed and snapshot from run_results.json as a step of its own
   ("dbt.<name>", with the dbt task as parent_step_id): status, start, end, rows affected.
4. Uploads dbt.log, run_results.json, manifest.json and the compiled SQL to the artifacts bucket
   and links them from the dbt task attempt (and each model) in obs.run_logs.
5. Raises DbtRunError if dbt failed, so the Airflow task fails.

Recording and uploading are fail-open, like the rest of run logging: a problem there writes a
warning, but only dbt's own result decides whether the task succeeds.
"""

from __future__ import annotations

import json
import logging
import os
import shutil
import subprocess
import tempfile
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any

from ..run_logging import EventType, LogLink, LogType, RunEvent, StepRef
from ..run_logging.links import s3_object_console_url, s3_prefix_console_url
from .airflow import current_logger, current_settings, step_ref

log = logging.getLogger(__name__)

RECORDED_RESOURCE_TYPES = frozenset({"model", "seed", "snapshot"})
_STATUS = {
    "success": EventType.SUCCESS,
    "pass": EventType.SUCCESS,
    "warn": EventType.SUCCESS,
    "error": EventType.FAILED,
    "fail": EventType.FAILED,
    "runtime error": EventType.FAILED,
    "skipped": EventType.SKIPPED,
}
_ARTIFACTS = ("logs/dbt.log", "target/run_results.json", "target/manifest.json")


class DbtRunError(RuntimeError):
    """dbt exited with an error."""


@dataclass(frozen=True)
class DbtNodeResult:
    unique_id: str
    name: str
    resource_type: str
    status: str
    started_at: datetime | None
    completed_at: datetime | None
    execution_time: float
    rows_affected: int | None
    message: str | None
    compiled_code: str | None = None  # the SQL dbt ran, for the AI logic check

    @property
    def step_id(self) -> str:
        return f"dbt.{self.name}"

    @property
    def event_type(self) -> EventType:
        return _STATUS.get(self.status, EventType.FAILED)


def parse_run_results(data: Mapping[str, Any]) -> list[DbtNodeResult]:
    results = []
    for item in data.get("results", []):
        unique_id = item["unique_id"]
        timing = {t.get("name"): t for t in item.get("timing", [])}
        window = timing.get("execute") or timing.get("compile") or {}
        rows = (item.get("adapter_response") or {}).get("rows_affected")
        results.append(
            DbtNodeResult(
                unique_id=unique_id,
                # unique_id is "<type>.<project>.<name>"; the name itself can contain dots.
                name=unique_id.split(".", 2)[-1],
                resource_type=unique_id.split(".")[0],
                status=str(item.get("status", "")).lower(),
                started_at=_timestamp(window.get("started_at")),
                completed_at=_timestamp(window.get("completed_at")),
                execution_time=float(item.get("execution_time") or 0.0),
                rows_affected=int(rows) if isinstance(rows, int) and rows >= 0 else None,
                message=item.get("message"),
                compiled_code=item.get("compiled_code") or None,
            )
        )
    return results


def run_dbt(
    context: Mapping[str, Any],
    *,
    project_dir: str | Path,
    command: Sequence[str],
    dbt_executable: str,
    env: Mapping[str, str] | None = None,
    s3_client: Any = None,
) -> list[DbtNodeResult]:
    """Run `dbt <command>` for the current task attempt. Returns the per-node results."""
    parent = step_ref(context)
    project_dir = Path(project_dir)
    workdir = Path(tempfile.mkdtemp(prefix="dbt-"))
    project = workdir / project_dir.name
    try:
        shutil.copytree(project_dir, project, ignore=shutil.ignore_patterns("target", "logs", "dbt_packages"))
        args = [dbt_executable, *command, "--project-dir", str(project), "--profiles-dir", str(project)]
        log.info("Running: %s", " ".join(args))
        process = subprocess.Popen(
            args,
            cwd=project,
            env={**os.environ, **(env or {})},
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
        )
        assert process.stdout is not None
        for line in process.stdout:
            log.info("dbt | %s", line.rstrip())
        returncode = process.wait()

        results = _read_results(project)
        links = _upload_artifacts(project, parent, s3_client)
        _record(parent, results, links)
    finally:
        shutil.rmtree(workdir, ignore_errors=True)

    if returncode != 0:
        failed = [r.name for r in results if r.event_type is EventType.FAILED]
        raise DbtRunError(f"dbt exited with code {returncode}" + (f"; failed: {', '.join(failed)}" if failed else ""))
    return results


def model_docs(project_dir: str | Path, model: str) -> dict[str, Any]:
    """The model's description and column descriptions, and its sources' docs, from the project's YAML files.

    Context for the AI logic check alongside the compiled SQL. Missing docs give empty values.
    """
    import yaml

    docs: dict[str, Any] = {"description": None, "columns": {}, "sources": {}}
    for path in sorted(Path(project_dir).glob("models/**/*.yml")):
        try:
            data = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
        except (OSError, yaml.YAMLError):
            log.warning("obs_sdk: could not read %s", path, exc_info=True)
            continue
        for entry in data.get("models") or []:
            if entry.get("name") == model:
                docs["description"] = entry.get("description")
                docs["columns"] = {c["name"]: c.get("description") for c in entry.get("columns") or [] if "name" in c}
        for source in data.get("sources") or []:
            for table in source.get("tables") or []:
                name = f"{source.get('schema') or source.get('name')}.{table.get('name')}"
                docs["sources"][name] = {
                    "description": table.get("description"),
                    "columns": {c["name"]: c.get("description") for c in table.get("columns") or [] if "name" in c},
                }
    return docs


def _read_results(project: Path) -> list[DbtNodeResult]:
    path = project / "target" / "run_results.json"
    if not path.exists():
        log.warning("obs_sdk: dbt wrote no run_results.json")
        return []
    try:
        return parse_run_results(json.loads(path.read_text()))
    except Exception:
        log.warning("obs_sdk: could not parse run_results.json", exc_info=True)
        return []


def artifacts_prefix(parent: StepRef) -> str:
    run_id = parent.run_id.replace(":", "_")
    return f"dbt/{parent.pipeline_id}/{run_id}/{parent.step_id}/attempt={parent.attempt}/"


def _upload_artifacts(project: Path, parent: StepRef, s3_client: Any) -> list[LogLink]:
    settings = current_settings()
    if settings is None or not settings.artifacts_bucket:
        log.warning("obs_sdk: no artifacts bucket configured; dbt logs are only in the task log")
        return []
    bucket, prefix = settings.artifacts_bucket, artifacts_prefix(parent)
    try:
        if s3_client is None:
            import boto3

            s3_client = boto3.client("s3", region_name=settings.region)
        files = [project / name for name in _ARTIFACTS] + sorted((project / "target" / "compiled").rglob("*.sql"))
        for path in files:
            if path.is_file():
                s3_client.upload_file(str(path), bucket, prefix + str(path.relative_to(project)))
    except Exception:
        log.warning("obs_sdk: could not upload dbt artifacts", exc_info=True)
        return []
    return [
        LogLink(parent, LogType.DBT_LOG, s3_object_console_url(settings.region, bucket, prefix + "logs/dbt.log")),
        LogLink(parent, LogType.DBT_ARTIFACTS, s3_prefix_console_url(settings.region, bucket, prefix)),
    ]


def _record(parent: StepRef, results: Sequence[DbtNodeResult], links: Sequence[LogLink]) -> None:
    events: list[RunEvent] = []
    all_links: list[LogLink] = list(links)
    dbt_log = next((link for link in links if link.log_type is LogType.DBT_LOG), None)
    recorded = [r for r in results if r.resource_type in RECORDED_RESOURCE_TYPES]
    for result in recorded:
        child = StepRef(
            pipeline_id=parent.pipeline_id,
            run_id=parent.run_id,
            step_id=result.step_id,
            attempt=parent.attempt,
            logical_date=parent.logical_date,
        )
        if result.started_at:
            events.append(
                RunEvent(child, EventType.STARTED, event_ts=result.started_at, parent_step_id=parent.step_id)
            )
        failed = result.event_type is EventType.FAILED
        terminal_kwargs: dict[str, Any] = {
            "parent_step_id": parent.step_id,
            "records_inserted": result.rows_affected,
            "error_message": result.message if failed else None,
            "details": {"unique_id": result.unique_id, "dbt_status": result.status, "execution_time": result.execution_time},
        }
        if result.completed_at:
            terminal_kwargs["event_ts"] = result.completed_at
        events.append(RunEvent(child, result.event_type, **terminal_kwargs))
        if dbt_log:
            all_links.append(LogLink(child, LogType.DBT_LOG, dbt_log.url))
    rows = [r.rows_affected for r in recorded if r.rows_affected is not None]
    events.append(
        RunEvent(
            parent,
            EventType.METRICS,
            records_inserted=sum(rows) if rows else None,
            details={"dbt_nodes": len(results), "dbt_models": len(recorded)},
        )
    )
    current_logger().record_batch(events, all_links)


def _timestamp(value: Any) -> datetime | None:
    if not value:
        return None
    try:
        return datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except ValueError:
        return None
