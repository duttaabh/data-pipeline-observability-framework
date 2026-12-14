"""Simulated CRM (customer source system): writes one business date of customer changes.

Trigger with conf {"business_date": "YYYY-MM-DD"} (2026-12-05 or later); optional "defects"
(see customer_lib.generator.Defects) for the data quality demo scenarios.

Output, under s3://<source bucket>/crm/customers/:
- snapshot/customers.csv.gz, once: every existing customer's profile when the changes start
- business_date=<date>/changes.csv.gz: the day's signups and profile changes (full profiles)
- business_date=<date>/_manifest.json, written last: the "extract complete" marker that
  customer_dimension waits for

Re-running a date replaces its files with identical data unless the defects change.
"""

from __future__ import annotations

import json
import logging
import os
import tempfile
from datetime import datetime, timezone

from airflow.sdk import Param, dag, get_current_context, task

from customer_lib import generator, reference
from obs_sdk.integrations.airflow import dag_callbacks, log_metrics, task_callbacks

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
    dag_id="customer_source_generator",
    schedule=None,
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    default_args={**task_callbacks(), "retries": 1},
    params={
        "business_date": Param(type="string", format="date", description="Day of customer changes to generate (YYYY-MM-DD)"),
        "seed": Param("obs-poc", type="string"),
        "defects": Param({}, type="object", description="Problems to inject, e.g. {\"duplicate\": 0.1}"),
    },
    tags=["customers", "source-simulator"],
    doc_md=__doc__,
    **dag_callbacks(),
)
def customer_source_generator():
    @task
    def ensure_snapshot() -> int:
        bucket, s3 = _setting("source_bucket"), _s3()
        if s3.list_objects_v2(Bucket=bucket, Prefix=reference.SNAPSHOT_KEY).get("KeyCount", 0):
            return 0
        with tempfile.NamedTemporaryFile(suffix=".csv.gz") as handle:
            rows = generator.generate_snapshot(handle)
            handle.flush()
            s3.upload_file(handle.name, bucket, reference.SNAPSHOT_KEY)
        log_metrics(records_inserted=rows)
        return rows

    @task
    def generate_changes() -> dict:
        params = get_current_context()["params"]
        day = reference.parse_business_date(params["business_date"])
        defects = generator.Defects.from_dict(params["defects"])
        bucket, s3 = _setting("source_bucket"), _s3()
        with tempfile.NamedTemporaryFile(suffix=".csv.gz") as handle:
            stats = generator.generate_changes(day, handle, seed=params["seed"], defects=defects)
            handle.flush()
            s3.upload_file(handle.name, bucket, reference.changes_key(day))
        manifest = {
            "business_date": day.isoformat(),
            "columns": list(reference.CHANGE_COLUMNS),
            "key": reference.changes_key(day),
            **stats.to_dict(),
            "seed": params["seed"],
            "defects": defects.to_dict(),
            "generated_at": datetime.now(timezone.utc).isoformat(),
        }
        s3.put_object(Bucket=bucket, Key=reference.manifest_key(day), Body=json.dumps(manifest, indent=2).encode(),
                      ContentType="application/json")
        log_metrics(records_inserted=stats.rows, details={"new": stats.new, "updates": stats.updates,
                                                          "injected": dict(stats.injected)})
        return stats.to_dict()

    ensure_snapshot() >> generate_changes()


customer_source_generator()
