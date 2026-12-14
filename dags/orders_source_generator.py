"""Simulated source system: writes one day of orders to the source bucket.

Trigger with conf {"order_date": "YYYY-MM-DD"}; optional "rows" (default: obs:ordersRowsPerDay)
and "defects" (see orders_lib.generator.Defects) for the data quality demo scenarios.

Output, under s3://<source bucket>/orders/order_date=<date>/:
- part-00000.csv.gz ... one gzip CSV per 500,000 rows, with a header row
- _manifest.json, written last: the source's "extract complete" marker that orders_pipeline waits for

It also writes customers/customers.csv.gz once (the customer reference file).
Re-running a date replaces that day's files with identical data unless rows or defects change.
"""

from __future__ import annotations

import json
import logging
import os
import tempfile
from datetime import datetime, timezone

from airflow.sdk import Param, dag, get_current_context, task

from obs_sdk.integrations.airflow import dag_callbacks, log_metrics, task_callbacks
from orders_lib import generator, reference

log = logging.getLogger(__name__)


def _setting(key: str) -> str:
    value = os.environ.get(f"AIRFLOW__OBS__{key.upper()}", "").strip()
    if not value:
        raise RuntimeError(f"AIRFLOW__OBS__{key.upper()} is not set")
    return value


def _s3():
    import boto3

    return boto3.client("s3", region_name=_setting("aws_region"))


@dag(
    dag_id="orders_source_generator",
    schedule=None,
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    default_args={**task_callbacks(), "retries": 1},
    params={
        "order_date": Param(type="string", format="date", description="Day of orders to generate (YYYY-MM-DD)"),
        "rows": Param(None, type=["null", "integer"], minimum=1, description="Rows for the day; default obs:ordersRowsPerDay"),
        "seed": Param("obs-poc", type="string"),
        "defects": Param({}, type="object", description="Problems to inject, e.g. {\"negative_amount\": 0.01}"),
    },
    tags=["orders", "source-simulator"],
    doc_md=__doc__,
    **dag_callbacks(),
)
def orders_source_generator():
    @task
    def plan_parts() -> list[dict]:
        params = get_current_context()["params"]
        order_date = reference.parse_order_date(params["order_date"])
        rows = int(params["rows"] or _setting("orders_rows_per_day"))
        generator.Defects.from_dict(params["defects"])  # fail fast on a bad defects spec
        # Clear the day's previous files so a smaller re-run doesn't leave stale parts behind.
        bucket, s3 = _setting("source_bucket"), _s3()
        listing = s3.list_objects_v2(Bucket=bucket, Prefix=reference.source_prefix(order_date))
        stale = [{"Key": obj["Key"]} for obj in listing.get("Contents", [])]
        if stale:
            s3.delete_objects(Bucket=bucket, Delete={"Objects": stale, "Quiet": True})
            log.info("Removed %d existing files for %s", len(stale), order_date)
        parts = reference.part_count(rows)
        sizes = [min(reference.ROWS_PER_PART, rows - i * reference.ROWS_PER_PART) for i in range(parts)]
        log.info("Generating %d rows for %s in %d parts", rows, order_date, parts)
        return [{"part": i, "rows": size} for i, size in enumerate(sizes)]

    @task
    def ensure_customers() -> int:
        bucket, s3 = _setting("source_bucket"), _s3()
        if s3.list_objects_v2(Bucket=bucket, Prefix=reference.CUSTOMERS_KEY).get("KeyCount", 0):
            return 0
        with tempfile.NamedTemporaryFile(suffix=".csv.gz") as handle:
            rows = generator.generate_customers(handle)
            handle.flush()
            s3.upload_file(handle.name, bucket, reference.CUSTOMERS_KEY)
        log_metrics(records_inserted=rows)
        return rows

    @task(max_active_tis_per_dagrun=8)
    def generate_part(spec: dict) -> dict:
        params = get_current_context()["params"]
        order_date = reference.parse_order_date(params["order_date"])
        defects = generator.Defects.from_dict(params["defects"])
        bucket, s3 = _setting("source_bucket"), _s3()
        with tempfile.NamedTemporaryFile(suffix=".csv.gz") as handle:
            stats = generator.generate_part(
                order_date, spec["part"], spec["rows"], handle, seed=params["seed"], defects=defects
            )
            handle.flush()
            s3.upload_file(handle.name, bucket, reference.part_key(order_date, spec["part"]))
        log_metrics(records_inserted=stats.rows)
        return stats.to_dict()

    @task
    def write_manifest(parts: list[dict]) -> dict:
        params = get_current_context()["params"]
        order_date = reference.parse_order_date(params["order_date"])
        defects = generator.Defects.from_dict(params["defects"])
        parts = sorted(parts, key=lambda p: p["part"])
        injected: dict[str, int] = {}
        for part in parts:
            for name, count in part["injected"].items():
                injected[name] = injected.get(name, 0) + count
        manifest = {
            "order_date": order_date.isoformat(),
            "columns": generator.header(defects),
            "parts": [{"key": reference.part_key(order_date, p["part"]), "rows": p["rows"]} for p in parts],
            "rows": sum(p["rows"] for p in parts),
            "seed": params["seed"],
            "defects": defects.to_dict(),
            "injected": injected,
            "generated_at": datetime.now(timezone.utc).isoformat(),
        }
        _s3().put_object(
            Bucket=_setting("source_bucket"),
            Key=reference.manifest_key(order_date),
            Body=json.dumps(manifest, indent=2).encode(),
            ContentType="application/json",
        )
        log_metrics(records_inserted=manifest["rows"])
        return {"rows": manifest["rows"], "parts": len(parts), "injected": injected}

    parts = generate_part.expand(spec=plan_parts())
    manifest = write_manifest(parts)
    ensure_customers() >> manifest


orders_source_generator()
