"""run_dbt() with a fake dbt executable, written to DuckDB and read back through obs.run_stats."""

from __future__ import annotations

import json
import stat
from pathlib import Path

import pytest
from conftest import SETTINGS, task_context

from obs_sdk.integrations import airflow as obs_airflow
from obs_sdk.integrations.dbt import DbtRunError, artifacts_prefix, parse_run_results, run_dbt
from obs_sdk.inventory import parse_pipeline, sync_inventory
from obs_sdk.run_logging import RunLogger, StepRef
from obs_sdk.settings import ObsSettings

RUN_RESULTS = {
    "results": [
        {
            "unique_id": "model.orders_dbt.daily_sales",
            "status": "success",
            "execution_time": 4.2,
            "message": "INSERT 0 10",
            "compiled_code": "select 1 as x",
            "adapter_response": {"rows_affected": 10, "code": "INSERT"},
            "timing": [
                {"name": "compile", "started_at": "2026-12-01T06:10:00.000000Z", "completed_at": "2026-12-01T06:10:01.000000Z"},
                {"name": "execute", "started_at": "2026-12-01T06:10:01.000000Z", "completed_at": "2026-12-01T06:10:05.200000Z"},
            ],
        },
        {
            "unique_id": "test.orders_dbt.not_null_daily_sales_country.abc",
            "status": "pass",
            "execution_time": 0.5,
            "adapter_response": {},
            "timing": [],
        },
    ]
}


def fake_dbt(tmp_path: Path, *, exit_code: int = 0, run_results: dict = RUN_RESULTS) -> str:
    """A stand-in for the dbt CLI that writes the files real dbt writes."""
    script = tmp_path / "dbt"
    script.write_text(
        "#!/usr/bin/env python3\n"
        "import json, sys, pathlib\n"
        "project = pathlib.Path(sys.argv[sys.argv.index('--project-dir') + 1])\n"
        "(project / 'target' / 'compiled' / 'orders_dbt').mkdir(parents=True, exist_ok=True)\n"
        "(project / 'logs').mkdir(exist_ok=True)\n"
        f"(project / 'target' / 'run_results.json').write_text(json.dumps({json.dumps(run_results)}))\n"
        "(project / 'target' / 'manifest.json').write_text('{}')\n"
        "(project / 'target' / 'compiled' / 'orders_dbt' / 'daily_sales.sql').write_text('select 1')\n"
        "(project / 'logs' / 'dbt.log').write_text('dbt log')\n"
        "print('Running with dbt=1.12.8', ' '.join(sys.argv[1:3]))\n"
        f"sys.exit({exit_code})\n"
    )
    script.chmod(script.stat().st_mode | stat.S_IEXEC)
    return str(script)


class FakeS3:
    def __init__(self) -> None:
        self.uploads: dict[str, str] = {}

    def upload_file(self, filename: str, bucket: str, key: str) -> None:
        self.uploads[key] = Path(filename).read_text()


@pytest.fixture
def project(tmp_path: Path) -> Path:
    project = tmp_path / "orders_dbt"
    (project / "models").mkdir(parents=True)
    (project / "dbt_project.yml").write_text("name: orders_dbt\n")
    return project


@pytest.fixture
def recorded(duckdb_store):
    settings = ObsSettings(**{**SETTINGS.__dict__, "artifacts_bucket": "artifacts-bucket"})
    obs_airflow.configure(RunLogger(duckdb_store, raise_errors=True), settings)
    sync_inventory(
        duckdb_store,
        [
            parse_pipeline(
                {
                    "pipeline": {"id": "orders_pipeline", "business_name": "Daily Orders to Revenue"},
                    "steps": [
                        {"id": "aggregate.dbt_build", "business_name": "Build daily revenue", "type": "dbt"},
                        {"id": "dbt.daily_sales", "business_name": "Daily revenue by country", "type": "dbt_model"},
                    ],
                }
            )
        ],
    )
    yield duckdb_store
    obs_airflow.reset()


def test_parse_run_results() -> None:
    model, test = parse_run_results(RUN_RESULTS)
    assert (model.name, model.resource_type, model.rows_affected, model.step_id) == ("daily_sales", "model", 10, "dbt.daily_sales")
    assert model.completed_at.isoformat() == "2026-12-01T06:10:05.200000+00:00"
    assert test.resource_type == "test" and test.rows_affected is None
    assert model.compiled_code == "select 1 as x" and test.compiled_code is None


def test_model_docs_reads_the_project_yaml() -> None:
    from conftest import REPO_ROOT

    from obs_sdk.integrations.dbt import model_docs

    docs = model_docs(REPO_ROOT / "dags" / "dbt" / "orders_dbt", "daily_sales")
    assert docs["description"].startswith("Daily revenue by store-local order date")
    assert docs["columns"]["order_count"] == "Orders that weren't cancelled."
    assert docs["sources"]["silver.orders"]["columns"]["order_date"].startswith("Store-local date")
    assert model_docs(REPO_ROOT / "dags" / "dbt" / "orders_dbt", "nope")["description"] is None


def test_run_records_models_uploads_artifacts_and_links_them(recorded, project, tmp_path) -> None:
    s3 = FakeS3()
    context = task_context("aggregate.dbt_build")
    run_dbt(context, project_dir=project, command=["build"], dbt_executable=fake_dbt(tmp_path), s3_client=s3)

    prefix = artifacts_prefix(StepRef("orders_pipeline", context["ti"].run_id, "aggregate.dbt_build", 1))
    assert prefix == "dbt/orders_pipeline/scheduled__2026-12-01T06_00_00+00_00/aggregate.dbt_build/attempt=1/"
    assert set(s3.uploads) == {
        prefix + "logs/dbt.log",
        prefix + "target/run_results.json",
        prefix + "target/manifest.json",
        prefix + "target/compiled/orders_dbt/daily_sales.sql",
    }
    assert not (project / "target").exists(), "the source project must stay untouched"

    rows = recorded.query(
        "select step_id, step_business_name, parent_step_id, status, records_inserted, duration_seconds, dbt_log_url, dbt_artifacts_url "
        "from obs.run_stats order by step_id"
    )
    by_step = {row["step_id"]: row for row in rows}
    model = by_step["dbt.daily_sales"]
    assert (model["step_business_name"], model["parent_step_id"], model["status"]) == (
        "Daily revenue by country", "aggregate.dbt_build", "SUCCESS")
    assert model["records_inserted"] == 10
    assert float(model["duration_seconds"]) == 4.2
    assert model["dbt_log_url"].startswith("https://us-east-1.console.aws.amazon.com/s3/object/artifacts-bucket?")
    parent = by_step["aggregate.dbt_build"]
    assert parent["records_inserted"] == 10
    assert parent["dbt_artifacts_url"].startswith("https://us-east-1.console.aws.amazon.com/s3/buckets/artifacts-bucket?")
    assert "dbt.not_null_daily_sales_country.abc" not in by_step, "tests aren't recorded as steps"


def test_failed_dbt_run_raises_and_records_the_failed_model(recorded, project, tmp_path) -> None:
    failing = {"results": [{**RUN_RESULTS["results"][0], "status": "error", "message": "relation silver.orders does not exist", "adapter_response": {}}]}
    with pytest.raises(DbtRunError, match="failed: daily_sales"):
        run_dbt(
            task_context("aggregate.dbt_build"),
            project_dir=project,
            command=["build"],
            dbt_executable=fake_dbt(tmp_path, exit_code=1, run_results=failing),
            s3_client=FakeS3(),
        )
    (model,) = recorded.query("select status, error_message from obs.run_stats where step_id = 'dbt.daily_sales'")
    assert model == {"status": "FAILED", "error_message": "relation silver.orders does not exist"}


def test_upload_problems_dont_fail_the_task(recorded, project, tmp_path) -> None:
    class BrokenS3:
        def upload_file(self, *args):
            raise ConnectionError("S3 unreachable")

    results = run_dbt(task_context("aggregate.dbt_build"), project_dir=project, command=["build"],
                      dbt_executable=fake_dbt(tmp_path), s3_client=BrokenS3())
    assert [r.name for r in results] == ["daily_sales", "not_null_daily_sales_country.abc"]
    (model,) = recorded.query("select status, dbt_log_url from obs.run_stats where step_id = 'dbt.daily_sales'")
    assert model == {"status": "SUCCESS", "dbt_log_url": None}
