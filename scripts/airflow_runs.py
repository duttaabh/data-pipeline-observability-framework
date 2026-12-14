#!/usr/bin/env python3
"""Trigger and follow DAG runs on the PoC's MWAA environment, using your AWS credentials.

Calls the Airflow REST API through MWAA's InvokeRestApi, so no Airflow login is needed.
The profile, region and stack come from deploy.env.

    python scripts/airflow_runs.py trigger obs_smoke_test --wait
    python scripts/airflow_runs.py trigger orders_pipeline --conf '{"order_date": "2026-12-11"}' --wait
    python scripts/airflow_runs.py backfill-orders                    # last 7 days, 10M rows each
    python scripts/airflow_runs.py backfill-orders --days 2 --rows 100000 --end-date 2026-12-11
    python scripts/airflow_runs.py backfill-customers --start-date 2026-12-05 --end-date 2026-12-19
    python scripts/airflow_runs.py record-run-params                  # params of runs logged before obs_sdk recorded them

backfill-orders loads one day at a time, oldest first: orders_source_generator writes the day's
extract, then orders_pipeline loads it. It stops at the first failed run. Days and rows default
to obs:ordersBackfillDays and obs:ordersRowsPerDay in infra/cdk.json.

backfill-customers first builds the customer dimension one business date at a time, oldest first
(customer_source_generator, then customer_dimension), and stops at the first failure, because
the dimension applies dates in order. Then it builds customer_orders for every date, carrying on
past failures: a date whose orders_pipeline run failed fails customer_orders' upstream check.
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO_ROOT / "scripts"))
from deploy_env import resolve  # noqa: E402

POLL_SECONDS = 20
FINAL_STATES = {"success", "failed"}


class Airflow:
    def __init__(self, session, environment: str) -> None:
        self._mwaa = session.client("mwaa")
        self.environment = environment

    def api(self, method: str, path: str, body: dict | None = None, query: dict | None = None) -> dict:
        request = {"Name": self.environment, "Method": method, "Path": path}
        if body is not None:
            request["Body"] = body
        if query:
            request["QueryParameters"] = query
        return self._mwaa.invoke_rest_api(**request)["RestApiResponse"]

    def trigger(self, dag_id: str, conf: dict | None = None) -> str:
        self.api("PATCH", f"/dags/{dag_id}", body={"is_paused": False})
        run = self.api("POST", f"/dags/{dag_id}/dagRuns", body={"logical_date": None, "conf": conf or {}})
        return run["dag_run_id"]

    def wait(self, dag_id: str, run_id: str, timeout_minutes: int = 120) -> str:
        deadline = time.time() + timeout_minutes * 60
        last = None
        while True:
            state = self.api("GET", f"/dags/{dag_id}/dagRuns/{run_id}")["state"]
            instances = self.api("GET", f"/dags/{dag_id}/dagRuns/{run_id}/taskInstances", query={"limit": "100"})
            summary = _summarize(instances.get("task_instances", []))
            if (state, summary) != last:
                print(f"  {datetime.now():%H:%M:%S} {dag_id} {state}: {summary}", flush=True)
                last = (state, summary)
            if state in FINAL_STATES:
                return state
            if time.time() > deadline:
                print(f"  gave up waiting after {timeout_minutes} minutes", flush=True)
                return state
            time.sleep(POLL_SECONDS)


def _summarize(instances: list[dict]) -> str:
    """Task states, with mapped task instances counted together (e.g. generate_part success x20)."""
    counts: dict[str, dict[str, int]] = {}
    for ti in instances:
        state = ti.get("state") or "none"
        counts.setdefault(ti["task_id"], {}).setdefault(state, 0)
        counts[ti["task_id"]][state] += 1
    parts = []
    for task_id, states in counts.items():
        text = "/".join(f"{state}x{n}" if n > 1 else state for state, n in sorted(states.items()))
        parts.append(f"{task_id}={text}")
    return ", ".join(parts)


def connect(args) -> Airflow:
    import boto3

    settings = resolve()
    profile, region, stack = settings.get("AWS_PROFILE"), settings.get("AWS_REGION"), settings["STACK_NAME"]
    if not region:
        raise SystemExit("No AWS region: set AWS_REGION in deploy.env")
    session = boto3.Session(profile_name=profile, region_name=region)
    outputs = session.client("cloudformation").describe_stacks(StackName=stack)["Stacks"][0]["Outputs"]
    environment = {o["OutputKey"]: o["OutputValue"] for o in outputs}["MwaaEnvironmentName"]
    print(f"AWS profile: {profile or '<default>'}  region: {region}  MWAA environment: {environment}")
    return Airflow(session, environment)


def cmd_record_run_params(args) -> int:
    """Record the parameters (conf) of past runs that have none in obs.run_info, from the Airflow API.

    obs_sdk records each run's parameters and business date when a task starts; runs from before
    that have none. This adds one pipeline-level METRICS event per such run, which changes no
    counts or statuses.
    """
    import warehouse

    from obs_sdk.integrations.airflow import run_details
    from obs_sdk.run_logging import EventType, RunEvent, RunLogger, StepRef

    airflow = connect(args)
    wh_session, stack = warehouse.aws_session(argparse.Namespace(profile=None, region=None, stack_name=None))
    store = warehouse.admin_store(wh_session, warehouse.stack_info(wh_session, stack))
    runs = store.query(
        "select r.pipeline_id, r.run_id, r.start_ts from obs.pipeline_run_stats r "
        "left join obs.run_info i on i.pipeline_run_id = r.pipeline_run_id where i.run_params is null order by r.start_ts"
    )
    events = []
    for run in runs:
        try:
            conf = airflow.api("GET", f"/dags/{run['pipeline_id']}/dagRuns/{run['run_id']}").get("conf") or {}
        except Exception as error:  # e.g. a run deleted from Airflow
            print(f"  {run['pipeline_id']} {run['run_id']}: skipped ({type(error).__name__})")
            continue
        details = run_details(conf)
        if not details:
            continue
        started = datetime.fromisoformat(str(run["start_ts"])).replace(tzinfo=timezone.utc) if run["start_ts"] else None
        events.append(RunEvent(StepRef(run["pipeline_id"], run["run_id"]), EventType.METRICS,
                               event_ts=started or datetime.now(timezone.utc),
                               details={**details, "source": "airflow_runs.py record-run-params"}))
        print(f"  {run['pipeline_id']} {run['run_id']}: {details.get('run_date', '-')} {json.dumps(details.get('params', {}))[:80]}")
    if events:
        RunLogger(store, raise_errors=True).record_batch(events, [])
    print(f"Recorded parameters for {len(events)} of {len(runs)} runs without them")
    return 0


def cdk_default(key: str):
    return json.loads((REPO_ROOT / "infra" / "cdk.json").read_text())["context"][f"obs:{key}"]


def cmd_trigger(args) -> int:
    airflow = connect(args)
    run_id = airflow.trigger(args.dag_id, json.loads(args.conf) if args.conf else None)
    print(f"Triggered {args.dag_id}: {run_id}")
    if not args.wait:
        return 0
    return 0 if airflow.wait(args.dag_id, run_id) == "success" else 1


def cmd_backfill(args) -> int:
    end = date.fromisoformat(args.end_date) if args.end_date else datetime.now(timezone.utc).date() - timedelta(days=1)
    days = args.days or int(cdk_default("ordersBackfillDays"))
    dates = [end - timedelta(days=offset) for offset in range(days - 1, -1, -1)]
    airflow = connect(args)
    rows_note = f"{args.rows:,} rows each" if args.rows else "obs:ordersRowsPerDay rows each"
    print(f"Backfilling {len(dates)} days, {dates[0]} to {dates[-1]}, {rows_note}")
    results = []
    for day in dates:
        started = time.time()
        for dag_id, conf in (
            ("orders_source_generator", {"order_date": day.isoformat(), **({"rows": args.rows} if args.rows else {})}),
            ("orders_pipeline", {"order_date": day.isoformat()}),
        ):
            run_id = airflow.trigger(dag_id, conf)
            print(f"{day} {dag_id}: {run_id}", flush=True)
            state = airflow.wait(dag_id, run_id)
            if state != "success":
                results.append((day, f"{dag_id} {state}", time.time() - started))
                _print_summary(results)
                return 1
        results.append((day, "loaded", time.time() - started))
    _print_summary(results)
    return 0


def cmd_backfill_customers(args) -> int:
    start, end = date.fromisoformat(args.start_date), date.fromisoformat(args.end_date)
    dates = [start + timedelta(days=offset) for offset in range((end - start).days + 1)]
    airflow = connect(args)
    print(f"Backfilling customers for {len(dates)} days, {dates[0]} to {dates[-1]}")
    results = []

    def run(dag_id: str, conf: dict, day: date) -> bool:
        started = time.time()
        run_id = airflow.trigger(dag_id, conf)
        print(f"{day} {dag_id}: {run_id}", flush=True)
        state = airflow.wait(dag_id, run_id)
        results.append((day, f"{dag_id} {state}", time.time() - started))
        return state == "success"

    if not args.facts_only:
        for day in dates:
            for dag_id in ("customer_source_generator", "customer_dimension"):
                if not run(dag_id, {"business_date": day.isoformat()}, day):
                    _print_summary(results)
                    return 1
    failed = 0
    for day in dates:
        failed += not run("customer_orders", {"order_date": day.isoformat()}, day)
    _print_summary(results)
    return 1 if failed else 0


def _print_summary(results) -> None:
    print("\nSummary:")
    for day, outcome, seconds in results:
        print(f"  {day}  {outcome:32} {seconds / 60:5.1f} min")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)
    trigger = sub.add_parser("trigger", help="Trigger one DAG run")
    trigger.add_argument("dag_id")
    trigger.add_argument("--conf", help="Run configuration as JSON")
    trigger.add_argument("--wait", action="store_true", help="Wait for the run and exit non-zero if it fails")
    trigger.set_defaults(func=cmd_trigger)
    backfill = sub.add_parser("backfill-orders", help="Generate and load several days of orders")
    backfill.add_argument("--days", type=int, help="Days to load (default: obs:ordersBackfillDays)")
    backfill.add_argument("--end-date", help="Last day to load, YYYY-MM-DD (default: yesterday, UTC)")
    backfill.add_argument("--rows", type=int, help="Rows per day (default: obs:ordersRowsPerDay)")
    backfill.set_defaults(func=cmd_backfill)
    customers = sub.add_parser("backfill-customers", help="Build the customer dimension, then customer orders, for a date range")
    customers.add_argument("--start-date", required=True, help="First business date, YYYY-MM-DD (2026-12-05 or later)")
    customers.add_argument("--end-date", required=True, help="Last business date, YYYY-MM-DD")
    customers.add_argument("--facts-only", action="store_true", help="Only build customer_orders (the dimension is done)")
    customers.set_defaults(func=cmd_backfill_customers)
    params = sub.add_parser("record-run-params", help="Record the parameters of runs logged before obs_sdk recorded them")
    params.set_defaults(func=cmd_record_run_params)
    args = parser.parse_args(argv)
    return args.func(args)


if __name__ == "__main__":
    sys.exit(main())
