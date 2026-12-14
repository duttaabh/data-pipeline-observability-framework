"""Steps of customer_orders: one row per order, with the customer version of the order's date.

    check_upstream    Daily Orders to Revenue and Customer Dimension both published the date
    build.dbt_build   dbt-core: silver.orders + gold.dim_customer -> gold_audit.fct_customer_orders
    build.validate    batch rules on gold_audit.fct_customer_orders
    ai_validate       AI rules: the model's logic, volume against recent days
    publish           gold_audit.fct_customer_orders -> gold.fct_customer_orders for the date
"""

from __future__ import annotations

import logging
from datetime import date
from typing import Any

from obs_sdk.store import RedshiftDataStore
from orders_lib.pipeline import Settings

from .dimension import create_tables

log = logging.getLogger(__name__)

# (pipeline, what shows it published the date). The pipeline's latest run for the date must
# have succeeded and published.
UPSTREAMS = (
    ("orders_pipeline", "select count(*) as n from gold.daily_sales where order_date = cast(:run_date as date)"),
    ("customer_dimension", "select count(*) as n from gold.dim_customer_loads where business_date = cast(:run_date as date)"),
)
_LATEST_RUN = """select r.run_id, r.status, r.start_ts
    from obs.pipeline_run_stats r
    join obs.run_info i on i.pipeline_run_id = r.pipeline_run_id
    where r.pipeline_id = cast(:pipeline_id as varchar(250)) and i.run_date = cast(:run_date as date)
    order by r.start_ts desc
    limit 1"""


class UpstreamNotReadyError(RuntimeError):
    """A pipeline this one reads from hasn't published the date."""


def _param(name: str, value: Any) -> dict[str, str]:
    return {"name": name, "value": str(value)}


def check_upstream(settings: Settings, order_date: date, store: RedshiftDataStore | None = None) -> dict[str, Any]:
    """Check that each upstream pipeline's latest run for the date succeeded and published it.

    Raises UpstreamNotReadyError naming every upstream that isn't ready, and why.
    """
    store = store or settings.store()
    create_tables(store)
    names = {r["pipeline_id"]: r["pipeline_business_name"]
             for r in store.query("select pipeline_id, pipeline_business_name from obs.pipelines")}
    problems, ready = [], {}
    for pipeline_id, published_sql in UPSTREAMS:
        name = names.get(pipeline_id, pipeline_id)
        params = [_param("pipeline_id", pipeline_id), _param("run_date", order_date.isoformat())]
        runs = store.query(_LATEST_RUN, params)
        if not runs:
            problems.append(f"{name} ({pipeline_id}) has no run for {order_date}; run it first")
            continue
        run = runs[0]
        if run["status"] == "RUNNING":
            problems.append(f"{name}'s run for {order_date} ({run['run_id']}) is still running")
        elif run["status"] != "SUCCESS":
            problems.append(f"{name}'s latest run for {order_date} ({run['run_id']}) {str(run['status']).lower()}, so its "
                            f"data for {order_date} is missing or not checked; fix it and re-run it first")
        elif int(store.query(published_sql, params[1:])[0]["n"]) == 0:
            problems.append(f"{name}'s latest run for {order_date} ({run['run_id']}) succeeded but published nothing for it")
        else:
            ready[pipeline_id] = run["run_id"]
    if problems:
        raise UpstreamNotReadyError(f"Upstream data for {order_date} isn't ready: " + "; ".join(problems))
    log.info("Upstream runs for %s: %s", order_date, ready)
    return ready


def audit_row_count(settings: Settings, order_date: date, store: RedshiftDataStore | None = None) -> int:
    """Rows dbt built in gold_audit.fct_customer_orders for the date (dbt doesn't report rows for a table)."""
    store = store or settings.store()
    return int(store.query("select count(*) as n from gold_audit.fct_customer_orders where order_date = cast(:d as date)",
                           [_param("d", order_date.isoformat())])[0]["n"])


_FACT_COLUMNS = ("order_id, order_date, order_ts, customer_sk, customer_id, customer_segment, customer_loyalty_tier, "
                 "country, channel, status, currency, amount")


def publish(settings: Settings, order_date: date, pipeline_run_id: str, store: RedshiftDataStore | None = None) -> int:
    """Replace the date's rows in gold.fct_customer_orders with the checked rows from gold_audit."""
    store = store or settings.store()
    create_tables(store)
    rows = audit_row_count(settings, order_date, store)
    if rows == 0:
        raise RuntimeError(f"gold_audit.fct_customer_orders has no rows for {order_date}; nothing to publish")
    store.execute_batch(
        [
            "delete from gold.fct_customer_orders where order_date = cast(:d as date)",
            f"""insert into gold.fct_customer_orders
                select {_FACT_COLUMNS}, cast(:pipeline_run_id as varchar(500)), getdate()
                from gold_audit.fct_customer_orders where order_date = cast(:d as date)""",
        ],
        [_param("d", order_date.isoformat()), _param("pipeline_run_id", pipeline_run_id)],
    )
    return rows
