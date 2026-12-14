"""scripts/phases: every phase script parses, and its --dry-run prints the commands it would run."""

from __future__ import annotations

import importlib.util
import subprocess
from pathlib import Path

import pytest
from conftest import REPO_ROOT

PHASES = REPO_ROOT / "scripts" / "phases"


def dry_run(script: str, *args: str, env: dict[str, str] | None = None) -> str:
    result = subprocess.run(["bash", str(PHASES / script), "--dry-run", *args], cwd=REPO_ROOT, capture_output=True, text=True,
                            env={"PATH": "/usr/bin:/bin:/usr/local/bin:/opt/homebrew/bin", **(env or {})}, timeout=60)
    assert result.returncode == 0, result.stderr
    return result.stdout


def commands(output: str) -> list[str]:
    return [line[2:] for line in output.splitlines() if line.startswith("+ ")]


@pytest.mark.parametrize("script", sorted(p.name for p in PHASES.glob("*.sh")))
def test_scripts_parse(script) -> None:
    assert subprocess.run(["bash", "-n", str(PHASES / script)], capture_output=True).returncode == 0


@pytest.mark.parametrize("script", sorted(p.name for p in PHASES.glob("phase*.sh")))
def test_every_phase_has_usage_and_a_dry_run(script) -> None:
    help_text = subprocess.run(["bash", str(PHASES / script), "--help"], cwd=REPO_ROOT, capture_output=True, text=True).stdout
    assert help_text.startswith("Phase ") and "Usage: scripts/phases/" in help_text
    assert commands(dry_run(script)), "prints at least one command"


def test_phase2_sets_up_the_warehouse_then_runs_the_demo_twice() -> None:
    assert commands(dry_run("phase2-run-logging.sh")) == [
        "python scripts/warehouse.py validate-inventory",
        "python scripts/warehouse.py setup",
        "python scripts/warehouse.py load-inventory",
        "python scripts/warehouse.py load-rules",
        "python scripts/airflow_runs.py trigger obs_run_logging_demo --wait",
        """python scripts/airflow_runs.py trigger obs_run_logging_demo --wait --conf '{"fail_publish": true}'""",
    ]


def test_phase3_passes_its_options_to_the_backfill() -> None:
    assert commands(dry_run("phase3-orders.sh", "--days", "2", "--rows", "100000")) == [
        "python scripts/airflow_runs.py backfill-orders --days 2 --rows 100000"]


def test_scenario_days_follow_scenario_start() -> None:
    phase4 = "\n".join(commands(dry_run("phase4-data-quality.sh", "3", env={"SCENARIO_START": "2027-01-10"})))
    assert '"order_date": "2027-01-12"' in phase4 and "2027-01-10" not in phase4, "only scenario 3, on the third day"
    phase5 = "\n".join(commands(dry_run("phase5-ai-checks.sh", "5", env={"SCENARIO_START": "2027-01-10"})))
    assert '{"order_date": "2027-01-15", "rows": 3000000}' in phase5


def test_scenario_10_restores_the_rules_file_it_changes() -> None:
    before = (REPO_ROOT / "config/dq_rules/orders_pipeline.yml").read_text()
    steps = commands(dry_run("phase5-ai-checks.sh", "10"))
    edit = next(i for i, c in enumerate(steps) if "rule_severity.py" in c)
    trigger = next(i for i, c in enumerate(steps) if "avg_per_customer" in c and i > edit)
    assert steps[edit + 1] == "python scripts/warehouse.py load-rules"
    assert steps[trigger + 1].startswith("cp ") and steps[trigger + 1].endswith(" config/dq_rules/orders_pipeline.yml")
    assert steps[trigger + 2] == "python scripts/warehouse.py load-rules"
    assert (REPO_ROOT / "config/dq_rules/orders_pipeline.yml").read_text() == before, "a dry run changes nothing"


def test_phase8_dates_and_scenarios() -> None:
    steps = commands(dry_run("phase8-customers.sh", "--end-date", "2026-12-19"))
    assert steps[0] == "python scripts/airflow_runs.py backfill-customers --start-date 2026-12-05 --end-date 2026-12-19"
    assert '"order_date": "2026-12-18", "demo_logic_bug": "strict_validity"' in steps[1]
    assert "customer_source_generator" in steps[2] and '"duplicate": 0.1' in steps[2]
    assert len(commands(dry_run("phase8-customers.sh", "--skip-scenarios"))) == 1


def test_rule_severity_changes_only_the_named_rule() -> None:
    spec = importlib.util.spec_from_file_location("rule_severity", PHASES / "rule_severity.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    text = (REPO_ROOT / "config/dq_rules/orders_pipeline.yml").read_text()
    changed = module.set_severity(text, "daily_sales_logic", "error")
    added = [line for line in changed.splitlines() if line not in text.splitlines()]
    assert added == ["    severity: error"]
    assert module.set_severity(changed, "daily_sales_logic", "error") == changed, "setting it again changes nothing"
    with pytest.raises(SystemExit, match="No rule nope"):
        module.set_severity(text, "nope", "error")
