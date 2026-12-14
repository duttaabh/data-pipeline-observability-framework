"""DAG integrity checks: every DAG imports cleanly under Airflow 3.3.1 and is in the job inventory."""

from __future__ import annotations

import importlib.util
from pathlib import Path

import pytest
from conftest import DAGS_DIR, INVENTORY_DIR

from obs_sdk.inventory import load_inventory_file


def test_no_import_errors(dag_bag) -> None:
    assert dag_bag.import_errors == {}


def test_every_dag_and_task_is_in_the_job_inventory(dag_bag) -> None:
    problems = []
    for dag_id, dag in sorted(dag_bag.dags.items()):
        path = INVENTORY_DIR / f"{dag_id}.yml"
        if not path.exists():
            problems.append(f"{dag_id}: no inventory file {path.relative_to(INVENTORY_DIR.parent.parent)}")
            continue
        steps = load_inventory_file(path).steps
        # dbt models are steps run inside a dbt task, not Airflow tasks of their own.
        inventory_tasks = {step.step_id for step in steps if step.type != "dbt_model"}
        task_ids = {task.task_id for task in dag.tasks}
        if missing := sorted(task_ids - inventory_tasks):
            problems.append(f"{dag_id}: tasks missing from the inventory: {missing}")
        if stale := sorted(inventory_tasks - task_ids):
            problems.append(f"{dag_id}: inventory steps that aren't tasks: {stale}")
    assert not problems, "\n".join(problems)


def test_smoke_test_dag(dag_bag) -> None:
    # Read from the parsed DAGs directly; get_dag() would need an Airflow metadata database.
    dag = dag_bag.dags.get("obs_smoke_test")
    assert dag is not None
    assert type(dag.timetable).__name__ == "NullTimetable", "smoke test must only run when triggered manually"
    assert {task.task_id for task in dag.tasks} == {"redshift_data_api", "bedrock_converse", "dbt_debug"}


ALL_DAGS = ["customer_dimension", "customer_orders", "customer_source_generator", "obs_run_logging_demo", "obs_smoke_test",
            "orders_pipeline", "orders_source_generator"]


@pytest.mark.parametrize("dag_id", ALL_DAGS)
def test_dag_tasks_are_instrumented(dag_bag, dag_id) -> None:
    from obs_sdk.integrations import airflow as obs_airflow

    dag = dag_bag.dags[dag_id]
    for task in dag.tasks:
        assert obs_airflow.on_task_start in _as_list(task.on_execute_callback), task.task_id
        assert obs_airflow.on_task_failure in _as_list(task.on_failure_callback), task.task_id
    assert obs_airflow.on_dag_failure in _as_list(dag.on_failure_callback)


def test_orders_pipeline_shape(dag_bag) -> None:
    dag = dag_bag.dags["orders_pipeline"]
    assert dag.max_active_runs == 1, "runs must not write silver and gold concurrently"
    order = ["read_from_source", "cleanse_conform", "aggregate.dbt_build", "aggregate.validate", "ai_validate", "publish", "ai_triage"]
    for upstream, downstream in zip(order, order[1:]):
        assert dag.get_task(upstream).downstream_task_ids == {downstream}, upstream
    assert dag.params["demo_logic_bug"] == "none", "the demo logic bug is off unless a run asks for it"
    assert dag.params["demo_ai_error"] is False


@pytest.mark.parametrize("dag_id, order", [
    ("customer_dimension", ["read_from_source", "stage_changes", "build_dimension", "validate", "ai_validate", "publish", "ai_triage"]),
    ("customer_orders", ["check_upstream", "build.dbt_build", "build.validate", "ai_validate", "publish", "ai_triage"]),
    ("customer_source_generator", ["ensure_snapshot", "generate_changes"]),
])
def test_customer_dag_shapes(dag_bag, dag_id, order) -> None:
    dag = dag_bag.dags[dag_id]
    assert dag.max_active_runs == 1 and type(dag.timetable).__name__ == "NullTimetable"
    for upstream, downstream in zip(order, order[1:]):
        assert dag.get_task(upstream).downstream_task_ids == {downstream}, upstream
    assert {t.task_id for t in dag.tasks} == set(order)


def test_customer_orders_demo_bug_is_off_by_default(dag_bag) -> None:
    assert dag_bag.dags["customer_orders"].params["demo_logic_bug"] == "none"


@pytest.mark.parametrize("dag_id", ["orders_pipeline", "customer_dimension", "customer_orders"])
def test_triage_runs_after_failures_without_changing_the_run_outcome(dag_bag, dag_id) -> None:
    triage = dag_bag.dags[dag_id].get_task("ai_triage")
    assert triage.is_teardown and not triage.on_failure_fail_dagrun
    assert triage.trigger_rule == "all_done_setup_success"


def test_helper_modules_are_not_parsed_as_dags(dag_bag) -> None:
    parsed = {Path(path).name for path in dag_bag.file_last_changed}
    assert parsed == {f"{dag_id}.py" for dag_id in ALL_DAGS}


def test_obs_setting_reports_missing_variable(monkeypatch) -> None:
    spec = importlib.util.spec_from_file_location("obs_smoke_test", DAGS_DIR / "obs_smoke_test.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)

    monkeypatch.delenv("AIRFLOW__OBS__REDSHIFT_WORKGROUP", raising=False)
    with pytest.raises(RuntimeError, match="AIRFLOW__OBS__REDSHIFT_WORKGROUP is not set"):
        module.obs_setting("redshift_workgroup")

    monkeypatch.setenv("AIRFLOW__OBS__REDSHIFT_WORKGROUP", "obs-poc")
    assert module.obs_setting("redshift_workgroup") == "obs-poc"


def _as_list(callbacks):
    if callbacks is None:
        return []
    return list(callbacks) if isinstance(callbacks, (list, tuple)) else [callbacks]
