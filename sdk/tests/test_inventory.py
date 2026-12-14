from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path

import pytest
import yaml

from obs_sdk import tables
from obs_sdk.inventory import InventoryError, load_inventory_dir, load_inventory_file, parse_pipeline, sync_inventory

VALID = {
    "pipeline": {
        "id": "orders_pipeline",
        "business_name": "Daily Orders to Revenue",
        "owner": "data-platform",
        "sla_minutes": 60,
        "criticality": "high",
    },
    "steps": [
        {"id": "read_from_source", "business_name": "Ingest orders from source", "type": "python"},
        {"id": "aggregate.dbt_build", "business_name": "Build daily revenue", "type": "dbt", "target_table": "gold_audit.daily_sales"},
    ],
}


def write(directory: Path, name: str, data: dict) -> Path:
    path = directory / f"{name}.yml"
    path.write_text(yaml.safe_dump(data))
    return path


def test_parses_a_valid_pipeline_and_orders_steps_by_position() -> None:
    pipeline = parse_pipeline(VALID)
    assert pipeline.business_name == "Daily Orders to Revenue"
    assert [(s.step_id, s.order) for s in pipeline.steps] == [("read_from_source", 1), ("aggregate.dbt_build", 2)]
    rows = pipeline.to_rows(datetime(2026, 12, 1, tzinfo=timezone.utc))
    assert rows[1]["pipeline_business_name"] == "Daily Orders to Revenue"
    assert rows[1]["step_business_name"] == "Build daily revenue"
    assert rows[1]["pipeline_active"] is True and rows[1]["step_active"] is True


def test_reports_every_problem_at_once() -> None:
    data = {
        "pipeline": {"id": "bad id!", "business_name": "", "sla_minutes": -5, "criticality": "urgent", "colour": "red"},
        "steps": [
            {"id": "a", "business_name": "A", "type": "python"},
            {"id": "a", "business_name": "A again", "type": "spark"},
            {"business_name": "no id", "type": "python", "active": "yes"},
        ],
    }
    with pytest.raises(InventoryError) as raised:
        parse_pipeline(data, source="bad.yml")
    message = str(raised.value)
    for expected in [
        "bad.yml",
        "pipeline: unknown keys ['colour']",
        "pipeline.id",
        "pipeline.business_name",
        "pipeline.sla_minutes",
        "pipeline.criticality",
        "duplicate step id 'a'",
        "steps[1].type",
        "steps[2].id",
        "steps[2].active",
    ]:
        assert expected in message


def test_requires_at_least_one_step() -> None:
    with pytest.raises(InventoryError, match="non-empty list"):
        parse_pipeline({"pipeline": VALID["pipeline"], "steps": []})


def test_file_name_must_match_pipeline_id(tmp_path: Path) -> None:
    path = write(tmp_path, "other_name", VALID)
    with pytest.raises(InventoryError, match="must match the file name"):
        load_inventory_file(path)


def test_directory_load(tmp_path: Path) -> None:
    write(tmp_path, "orders_pipeline", VALID)
    assert [p.pipeline_id for p in load_inventory_dir(tmp_path)] == ["orders_pipeline"]
    with pytest.raises(InventoryError, match="No inventory files"):
        load_inventory_dir(tmp_path / "empty")


def test_sync_replaces_a_pipelines_rows_and_drops_removed_steps(duckdb_store) -> None:
    sync_inventory(duckdb_store, [parse_pipeline(VALID)])
    other = {"pipeline": {"id": "other", "business_name": "Other"}, "steps": [{"id": "x", "business_name": "X", "type": "sql"}]}
    sync_inventory(duckdb_store, [parse_pipeline(other)])

    shorter = {"pipeline": {**VALID["pipeline"], "business_name": "Renamed"}, "steps": VALID["steps"][:1]}
    written = sync_inventory(duckdb_store, [parse_pipeline(shorter)])

    assert written == 1
    rows = duckdb_store.query(f"select pipeline_id, step_id, pipeline_business_name from {tables.JOB_INVENTORY} order by 1, 2")
    assert rows == [
        {"pipeline_id": "orders_pipeline", "step_id": "read_from_source", "pipeline_business_name": "Renamed"},
        {"pipeline_id": "other", "step_id": "x", "pipeline_business_name": "Other"},
    ]


def test_repo_inventory_files_are_valid() -> None:
    inventory_dir = Path(__file__).resolve().parents[2] / "config" / "inventory"
    assert load_inventory_dir(inventory_dir)
