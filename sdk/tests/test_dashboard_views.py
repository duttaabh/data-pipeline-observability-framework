"""The QuickSight dashboard views (sql/views/030_dashboard_views.sql) on DuckDB."""

from __future__ import annotations

import json
from datetime import datetime, timezone

import pytest
from conftest import REPO_ROOT, T0, dag_context, minutes, task_context

from obs_sdk.data_quality import load_rules_dir, sync_rules
from obs_sdk.integrations import airflow as obs_airflow
from obs_sdk.inventory import load_inventory_dir, sync_inventory

OK_RUN = "scheduled__2026-12-01T06:00:00+00:00"
FAILED_RUN = "scheduled__2026-12-02T06:00:00+00:00"


@pytest.fixture
def store(configured):
    inventory = load_inventory_dir(REPO_ROOT / "config" / "inventory")
    sync_inventory(configured, inventory)
    sync_rules(configured, load_rules_dir(REPO_ROOT / "config" / "dq_rules", {p.pipeline_id: [s.step_id for s in p.steps] for p in inventory}))
    return configured


def run(store, run_id: str, *, order_date: str, fail_step: str | None = None, start=T0) -> None:
    params = {"order_date": order_date, "demo_logic_bug": "none"}
    for i, step in enumerate(["read_from_source", "cleanse_conform"]):
        context = task_context(step, run_id=run_id, start=start + minutes(i), params=params)
        obs_airflow.on_task_start(context)
        if step == fail_step:
            obs_airflow.on_task_failure(task_context(step, run_id=run_id, exception=RuntimeError("blocked")))
            obs_airflow.on_dag_failure(dag_context(run_id=run_id, reason="task_failure"))
            return
        obs_airflow.on_task_success(task_context(step, run_id=run_id))
    obs_airflow.on_dag_success(dag_context(run_id=run_id))


def result(store, run_id: str, rule_id: str, status: str, *, at: datetime, **extra) -> str:
    result_id = f"{run_id}-{rule_id}-{at:%H%M%S}"
    store.insert({"obs.dq_stats": [{
        "dq_result_id": result_id, "pipeline_run_id": f"orders_pipeline/{run_id}", "pipeline_id": "orders_pipeline",
        "run_id": run_id, "step_id": extra.pop("step_id", "cleanse_conform"), "attempt": 1, "rule_id": rule_id,
        "rule_version": "v", "rule_type": extra.pop("rule_type", "not_null"), "category": extra.pop("category", "deterministic"),
        "severity": "error", "table_name": "staging.orders", "status": status, "message": f"{rule_id} {status}",
        "rows_checked": 100, "rows_failed": 5 if status != "PASS" else 0, "evaluated_at": at, **extra}]})
    return result_id


def bad_record(store, run_id: str, n: int, attempt: int) -> None:
    store.insert({"dq.bad_records": [{
        "bad_record_id": f"{run_id}-{attempt}-{i}", "pipeline_run_id": f"orders_pipeline/{run_id}", "pipeline_id": "orders_pipeline",
        "step_id": "cleanse_conform", "attempt": attempt, "source_table": "staging.orders", "target_table": "silver.orders",
        "record_key": f"O{i}", "record": {"order_id": f"O{i}", "country": "BR"}, "failed_rule_ids": ["orders_required_fields"],
        "status": "new", "quarantined_at": T0} for i in range(n)]})


def test_runs_show_business_date_dq_outcome_triage_and_links(store) -> None:
    run(store, OK_RUN, order_date="2026-12-18")
    run(store, FAILED_RUN, order_date="2026-12-19", fail_step="cleanse_conform", start=T0 + minutes(60))
    t = datetime(2026, 12, 1, 6, 5, tzinfo=timezone.utc)
    result(store, OK_RUN, "orders_required_fields", "PASS", at=t)
    result(store, OK_RUN, "orders_required_fields", "WARN", at=t.replace(minute=6))  # a later attempt wins
    ai = result(store, OK_RUN, "orders_distribution_drift", "WARN", at=t, step_id="ai_validate", category="ai",
                rule_type="ai_distribution_drift", ai_verdict="FAIL", ai_summary="GB amounts are 100x",
                ai_findings=[{"issue": "a"}, {"issue": "b"}])
    store.insert({"obs.dq_logs": [{"dq_result_id": ai, "log_type": "ai_transcript", "url": "https://s3/console/x",
                                   "reference": "s3://b/k.json", "created_at": t}]})
    result(store, FAILED_RUN, "orders_bad_record_ratio", "FAIL", at=t.replace(hour=7), rule_type="bad_record_ratio")
    bad_record(store, FAILED_RUN, 3, attempt=1)
    bad_record(store, FAILED_RUN, 2, attempt=2)  # only the latest attempt counts
    store.insert({"obs.run_triage": [{
        "triage_id": "t1", "pipeline_run_id": f"orders_pipeline/{FAILED_RUN}", "pipeline_id": "orders_pipeline", "run_id": FAILED_RUN,
        "step_id": "ai_triage", "attempt": 1, "run_outcome": "FAILED", "status": "DONE", "category": "source_data",
        "likely_cause": "Bad source rows", "summary": "Nothing was loaded.", "suggested_actions": ["Fix the feed"],
        "transcript_uri": "s3://artifacts-bucket/ai-transcripts/orders_pipeline/scheduled__2026-12-02T06_00_00+00_00/ai_triage/attempt=1/triage.json",
        "created_at": t}]})

    runs = {r["run_id"]: r for r in store.query("select * from obs.dash_runs")}
    ok, failed = runs[OK_RUN], runs[FAILED_RUN]
    assert str(ok["run_date"]) == "2026-12-18" and json.loads(ok["run_params"])["demo_logic_bug"] == "none"
    assert (ok["status"], ok["dq_status"], ok["rules_evaluated"], ok["rules_warned"]) == ("SUCCESS", "WARN", 2, 2)
    assert ok["airflow_run_url"].endswith("/dags/orders_pipeline/runs/scheduled__2026-12-01T06%3A00%3A00%2B00%3A00")
    assert (failed["status"], failed["dq_status"], failed["bad_records"]) == ("FAILED", "FAIL", 2)
    assert (failed["triage_category"], failed["triage_summary"]) == ("source_data", "Nothing was loaded.")

    results = store.query("select rule_id, rule_name, status, is_latest, ai_finding_count, ai_transcript_url, run_date, "
                          "step_business_name from obs.dash_dq_results order by evaluated_at, rule_id")
    latest = [r for r in results if r["rule_id"] == "orders_required_fields" and r["is_latest"] == 1]
    assert [r["status"] for r in latest] == ["WARN"] and latest[0]["rule_name"] == "Required fields are present"
    (drift,) = [r for r in results if r["rule_id"] == "orders_distribution_drift"]
    assert drift["ai_finding_count"] == 2 and drift["ai_transcript_url"] == "https://s3/console/x"
    assert drift["step_business_name"] == "AI review of the day's data" and str(drift["run_date"]) == "2026-12-18"

    (triage,) = store.query("select * from obs.dash_triage")
    assert triage["transcript_url"] == (
        "https://us-east-1.console.aws.amazon.com/s3/object/artifacts-bucket?region=us-east-1&bucketType=general&prefix="
        "ai-transcripts%2Forders_pipeline%2Fscheduled__2026-12-02T06_00_00%2B00_00%2Fai_triage%2Fattempt%3D1%2Ftriage.json"
    )
    assert json.loads(triage["suggested_actions"]) == ["Fix the feed"]

    bad = store.query("select count(*) as n, max(record) as record, max(run_date) as d from obs.dash_bad_records")[0]
    assert bad["n"] == 5 and json.loads(bad["record"])["country"] == "BR" and str(bad["d"]) == "2026-12-19"

    steps = store.query("select step_id, status, run_status, run_date from obs.dash_step_attempts where run_id = :r order by start_ts",
                        [{"name": "r", "value": FAILED_RUN}])
    assert [(s["step_id"], s["status"], s["run_status"]) for s in steps] == [
        ("read_from_source", "SUCCESS", "FAILED"), ("cleanse_conform", "FAILED", "FAILED")]


def test_pipeline_status_shows_pipelines_that_never_ran(store) -> None:
    run(store, OK_RUN, order_date="2026-12-18")
    status = {r["pipeline_id"]: r for r in store.query("select * from obs.dash_pipeline_status")}
    assert status["returns_pipeline"]["health"] == "NEVER_RUN"
    assert status["returns_pipeline"]["pipeline_business_name"] == "Daily Returns and Refunds"
    orders = status["orders_pipeline"]
    assert orders["last_run_status"] == "SUCCESS" and str(orders["last_run_date"]) == "2026-12-18"
    assert orders["health"] in ("HEALTHY", "NO_RECENT_RUN")
    assert set(status) >= {"obs_smoke_test", "orders_source_generator", "obs_run_logging_demo"}


def test_a_pipeline_that_isnt_in_the_inventory_still_shows(store) -> None:
    obs_airflow.on_task_start(task_context("step", dag_id="unregistered_dag", run_id=OK_RUN))
    obs_airflow.on_dag_success(dag_context(dag_id="unregistered_dag", run_id=OK_RUN))
    (row,) = store.query("select pipeline_business_name, registered, health from obs.dash_pipeline_status where pipeline_id = 'unregistered_dag'")
    assert row["pipeline_business_name"] == "unregistered_dag" and row["registered"] == "No"


def test_drill_down_keys_pick_the_latest_run_overall_and_per_date(store) -> None:
    first = "scheduled__2026-12-03T06:00:00+00:00"
    rerun = "scheduled__2026-12-03T09:00:00+00:00"
    run(store, OK_RUN, order_date="2026-12-18")
    run(store, first, order_date="2026-12-19", fail_step="cleanse_conform", start=T0 + minutes(60))
    run(store, rerun, order_date="2026-12-19", start=T0 + minutes(120))  # the 12-19 re-run that succeeded
    runs = {r["run_id"]: r for r in store.query("select * from obs.dash_runs where pipeline_id = 'orders_pipeline'")}
    assert runs[rerun]["run_key"] == f"2026-12-19|Daily Orders to Revenue|orders_pipeline/{rerun}"
    assert (runs[rerun]["is_latest_run"], runs[rerun]["is_latest_for_date"]) == (1, 1)
    assert (runs[first]["is_latest_run"], runs[first]["is_latest_for_date"]) == (0, 0)
    assert (runs[OK_RUN]["is_latest_run"], runs[OK_RUN]["is_latest_for_date"], runs[OK_RUN]["run_date_key"]) == (0, 1, "2026-12-18")

    days = {(r["pipeline_id"], r["date_key"]): r for r in store.query("select * from obs.dash_pipeline_days")}
    assert days[("orders_pipeline", "Latest")]["run_key"] == runs[rerun]["run_key"]
    assert days[("orders_pipeline", "2026-12-19")]["health"] == "HEALTHY", "the date shows its latest run, the re-run"
    assert days[("orders_pipeline", "2026-12-19")]["runs_on_date"] == 2
    assert days[("orders_pipeline", "2026-12-18")]["run_key"] == runs[OK_RUN]["run_key"]
    assert days[("returns_pipeline", "Latest")]["health"] == "NEVER_RUN"
    assert (days[("returns_pipeline", "2026-12-18")]["health"], days[("returns_pipeline", "2026-12-18")]["run_key"]) == ("NO_RUN", "Latest")
    assert {k[1] for k in days} == {"Latest", "2026-12-18", "2026-12-19"}

    # Child views carry the run's key, so a run selection filters them.
    steps = store.query("select distinct run_key, is_latest_run from obs.dash_step_attempts where run_id = :r", [{"name": "r", "value": rerun}])
    assert steps == [{"run_key": runs[rerun]["run_key"], "is_latest_run": 1}]


def test_what_needs_attention_lists_unhealthy_pipelines_with_their_steps(store) -> None:
    run(store, OK_RUN, order_date="2026-12-18")
    run(store, FAILED_RUN, order_date="2026-12-19", fail_step="cleanse_conform", start=T0 + minutes(60))
    result(store, OK_RUN, "orders_required_fields", "WARN", at=datetime(2026, 12, 1, 6, 5, tzinfo=timezone.utc))

    steps = {s["step_id"]: s for s in store.query("select * from obs.dash_step_attempts where run_id = :r", [{"name": "r", "value": OK_RUN}])}
    warned, fine = steps["cleanse_conform"], steps["read_from_source"]
    assert (warned["attention"], warned["attention_order"], warned["rules_warned"]) == ("Rule warnings", 3, 1)
    assert warned["issue"] == "1 rule warning: Required fields are present"
    assert (fine["attention"], fine["attention_order"], fine["issue"]) == (None, 5, None)

    rows = store.query("select * from obs.dash_attention")
    by_key = {(r["date_key"], r["pipeline_id"]): r for r in rows}
    latest = by_key[("Latest", "orders_pipeline")]  # the 12-19 run that failed is the latest
    assert (latest["attention"], latest["step_id"], latest["step_attention"]) == ("Failed", "cleanse_conform", "Failed")
    assert "blocked" in latest["issue"]
    day = by_key[("2026-12-18", "orders_pipeline")]
    assert (day["attention"], day["step_id"], day["issue"]) == (
        "Succeeded with warnings", "cleanse_conform", "1 rule warning: Required fields are present")
    assert by_key[("Latest", "returns_pipeline")]["issue"] == "Has never run"
    assert (by_key[("2026-12-18", "returns_pipeline")]["issue"], by_key[("2026-12-18", "returns_pipeline")]["step_id"]) == (
        "No run on this date", None)
    assert "HEALTHY" not in {r["health"] for r in rows}
    assert len([r for r in rows if r["pipeline_id"] == "orders_pipeline"]) == 3, "one row per affected step and date key"


def test_runs_count_ai_checks_and_findings_and_bad_rows_flag_the_latest_attempt(store) -> None:
    run(store, OK_RUN, order_date="2026-12-18")
    t = datetime(2026, 12, 1, 6, 5, tzinfo=timezone.utc)
    result(store, OK_RUN, "orders_required_fields", "PASS", at=t)
    result(store, OK_RUN, "orders_distribution_drift", "WARN", at=t, step_id="ai_validate", category="ai",
           rule_type="ai_distribution_drift", ai_verdict="FAIL", ai_findings=[{"issue": "a"}, {"issue": "b"}])
    result(store, OK_RUN, "orders_volume_variance", "PASS", at=t, step_id="ai_validate", category="ai",
           rule_type="ai_variance", ai_verdict="PASS", ai_findings=[])
    (row,) = store.query("select ai_checks, ai_checks_flagged, ai_findings from obs.dash_runs")
    assert (row["ai_checks"], row["ai_checks_flagged"], row["ai_findings"]) == (2, 1, 2)
    (day,) = store.query("select ai_findings, retried_attempts from obs.dash_pipeline_days where pipeline_id = 'orders_pipeline' and date_key = 'Latest'")
    assert (day["ai_findings"], day["retried_attempts"]) == (2, 0)

    bad_record(store, OK_RUN, 3, attempt=1)
    bad_record(store, OK_RUN, 2, attempt=2)
    flags = store.query("select attempt, sum(is_latest_attempt) as latest, count(*) as n from obs.dash_bad_records group by attempt order by attempt")
    assert [(f["attempt"], f["latest"], f["n"]) for f in flags] == [(1, 0, 3), (2, 2, 2)]


def test_step_choices_follow_the_chosen_pipeline(store) -> None:
    run(store, OK_RUN, order_date="2026-12-18")
    choices = store.query("select pipeline_choice, step_choice, sort_order from obs.dash_step_choices order by pipeline_choice, sort_order")
    orders = [c["step_choice"] for c in choices if c["pipeline_choice"] == "Daily Orders to Revenue"]
    assert orders[0] == "All" and orders[1:3] == ["Ingest orders from source", "Cleanse and conform orders"], "inventory order"
    every = {c["step_choice"] for c in choices if c["pipeline_choice"] == "All"}
    assert {"All", "Ingest orders from source", "Cleanse and conform orders"} <= every
    assert {c["pipeline_choice"] for c in choices} >= {"All", "Daily Orders to Revenue", "Daily Returns and Refunds"}
    assert len({(c["pipeline_choice"], c["step_choice"]) for c in choices}) == len(choices), "no duplicates"
