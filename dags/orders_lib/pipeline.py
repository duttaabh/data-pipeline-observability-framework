"""Steps of orders_pipeline. All data processing runs in S3 or Redshift; the MWAA worker only
issues requests, so the steps work the same at 10 million rows as at 10 thousand.

Values go to Redshift as Data API parameters. Bucket names (from configuration) and the run's
order date (validated as YYYY-MM-DD) are the only values written into SQL text, because COPY
paths can't be parameters.

Data quality (docs/data-quality-rules.md): cleanse_conform checks the source headers before
COPY, tags every staged row with the row rules it fails, and merges only clean rows into silver
while moving the bad rows to dq.bad_records in the same transaction. validate runs the batch
rules on gold_audit, then ai_validate the AI rules (docs/ai-validation.md), before publish. All
record their results in obs.dq_stats and obs.dq_logs.
"""

from __future__ import annotations

import json
import logging
import os
from concurrent.futures import ThreadPoolExecutor
from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path
from typing import Any

from obs_sdk.ai import AIValidator, BedrockJudge, TranscriptStore
from obs_sdk.data_quality import RuleEngine, RuleResult, blocking
from obs_sdk.data_quality.headers import read_csv_headers
from obs_sdk.sql_scripts import split_statements
from obs_sdk.store import RedshiftDataStore

from . import reference

log = logging.getLogger(__name__)

SQL_DIR = Path(__file__).resolve().parent / "sql"
# COPY of 10 million rows and the MERGE into silver can take minutes.
STATEMENT_TIMEOUT_SECONDS = 3600
_COPY_THREADS = 8


CHECKED_TABLE = "staging.orders_checked"
KEY_COLUMN = "order_id"


class SourceNotReadyError(RuntimeError):
    """The source extract for the date isn't complete (no manifest)."""


@dataclass
class StepOutcome:
    """Counts and data quality results of a step. `blocked` holds the results that stop the run."""

    counts: dict[str, int]
    results: list[RuleResult] = field(default_factory=list)

    @property
    def blocked(self) -> list[RuleResult]:
        return blocking(self.results)


@dataclass(frozen=True)
class Settings:
    region: str
    source_bucket: str
    bronze_bucket: str
    redshift_workgroup: str
    redshift_database: str

    @classmethod
    def from_env(cls) -> Settings:
        def get(key: str) -> str:
            value = os.environ.get(f"AIRFLOW__OBS__{key.upper()}", "").strip()
            if not value:
                raise RuntimeError(f"AIRFLOW__OBS__{key.upper()} is not set")
            return value

        return cls(
            region=get("aws_region"),
            source_bucket=get("source_bucket"),
            bronze_bucket=get("bronze_bucket"),
            redshift_workgroup=get("redshift_workgroup"),
            redshift_database=get("redshift_database"),
        )

    def store(self) -> RedshiftDataStore:
        return RedshiftDataStore(
            workgroup=self.redshift_workgroup,
            database=self.redshift_database,
            region=self.region,
            timeout_seconds=STATEMENT_TIMEOUT_SECONDS,
        )

    def s3(self):
        import boto3

        return boto3.client("s3", region_name=self.region)


def _param(name: str, value: Any) -> dict[str, str]:
    return {"name": name, "value": str(value)}


# Step 1 --------------------------------------------------------------------------------


def read_from_source(settings: Settings, order_date: date, s3: Any = None) -> dict[str, Any]:
    """Copy the day's extract from the source bucket to bronze (S3 server-side copies)."""
    s3 = s3 or settings.s3()
    try:
        manifest = json.loads(
            s3.get_object(Bucket=settings.source_bucket, Key=reference.manifest_key(order_date))["Body"].read()
        )
    except s3.exceptions.NoSuchKey:
        raise SourceNotReadyError(
            f"No complete extract for {order_date}: s3://{settings.source_bucket}/{reference.manifest_key(order_date)} "
            "is missing. Run orders_source_generator for this date first."
        ) from None

    prefix = reference.source_prefix(order_date)
    existing = s3.list_objects_v2(Bucket=settings.bronze_bucket, Prefix=prefix).get("Contents", [])
    if existing:
        s3.delete_objects(Bucket=settings.bronze_bucket, Delete={"Objects": [{"Key": o["Key"]} for o in existing], "Quiet": True})

    if not s3.list_objects_v2(Bucket=settings.source_bucket, Prefix=reference.CUSTOMERS_KEY).get("Contents"):
        raise SourceNotReadyError(
            f"s3://{settings.source_bucket}/{reference.CUSTOMERS_KEY} is missing. Run orders_source_generator first."
        )
    # The customers file is reference data for the data quality rules; COPY reads only bronze.
    keys = [part["key"] for part in manifest["parts"]] + [reference.manifest_key(order_date), reference.CUSTOMERS_KEY]

    def copy(key: str) -> int:
        s3.copy({"Bucket": settings.source_bucket, "Key": key}, settings.bronze_bucket, key)
        return s3.head_object(Bucket=settings.bronze_bucket, Key=key)["ContentLength"]

    with ThreadPoolExecutor(max_workers=_COPY_THREADS) as pool:
        sizes = list(pool.map(copy, keys))
    log.info("Copied %d files (%.1f MB) to s3://%s/%s", len(keys), sum(sizes) / 1e6, settings.bronze_bucket, prefix)
    part_bytes = sum(sizes[: len(manifest["parts"])])
    return {"rows": manifest["rows"], "files": len(manifest["parts"]), "bytes": part_bytes, "columns": manifest["columns"]}


# Step 2 --------------------------------------------------------------------------------


def create_tables(store: RedshiftDataStore) -> None:
    store.execute_batch(split_statements((SQL_DIR / "tables.sql").read_text()))


def refresh_countries(store: RedshiftDataStore) -> None:
    params, values = [], []
    for i, country in enumerate(reference.COUNTRIES):
        values.append(f"(:c{i}, :cur{i}, :off{i})")
        params += [_param(f"c{i}", country.code), _param(f"cur{i}", country.currency), _param(f"off{i}", country.utc_offset_minutes)]
    store.execute_batch(
        ["delete from silver.countries", f"insert into silver.countries (country, currency, utc_offset_minutes) values {', '.join(values)}"],
        params,
    )


def refresh_customers(settings: Settings, store: RedshiftDataStore) -> None:
    """Reload silver.customers from the bronze copy of the customers file (one transaction)."""
    store.execute_batch([
        "delete from silver.customers",
        f"copy silver.customers (customer_id, country, signup_date) from 's3://{settings.bronze_bucket}/{reference.CUSTOMERS_KEY}' "
        f"iam_role default format as csv gzip ignoreheader 1 region '{settings.region}'",
    ])


def copy_statement(settings: Settings, order_date: date) -> str:
    columns = ", ".join(reference.SOURCE_COLUMNS)
    location = f"s3://{settings.bronze_bucket}/{reference.source_prefix(order_date)}part-"
    return (
        f"copy staging.orders ({columns}) from '{location}' iam_role default "
        f"format as csv gzip ignoreheader 1 emptyasnull blanksasnull region '{settings.region}'"
    )


# Merges the rows that passed every quarantine rule. The row rules have already checked that
# their values convert to these types, so the casts can't fail.
MERGE_STATEMENTS = [
    # Typed rows. order_date is the store-local date of the order (business definition).
    f"""create temp table orders_typed as
    select
        s.order_id,
        s.customer_id,
        s.order_ts::timestamp as order_ts,
        dateadd(minute, coalesce(c.utc_offset_minutes, 0), s.order_ts::timestamp)::date as order_date,
        s.amount::decimal(14,2) as amount,
        s.currency,
        s.status,
        s.country,
        s.channel,
        cast(:order_date as date) as source_file_date,
        cast(:pipeline_run_id as varchar(500)) as pipeline_run_id,
        getdate() as loaded_at
    from {CHECKED_TABLE} s
    left join silver.countries c on c.country = s.country
    where s.failed_rules = ','""",
    """merge into silver.orders using orders_typed
    on silver.orders.order_id = orders_typed.order_id
    when matched then update set
        customer_id = orders_typed.customer_id,
        order_ts = orders_typed.order_ts,
        order_date = orders_typed.order_date,
        amount = orders_typed.amount,
        currency = orders_typed.currency,
        status = orders_typed.status,
        country = orders_typed.country,
        channel = orders_typed.channel,
        source_file_date = orders_typed.source_file_date,
        pipeline_run_id = orders_typed.pipeline_run_id,
        loaded_at = orders_typed.loaded_at
    when not matched then insert values (
        orders_typed.order_id, orders_typed.customer_id, orders_typed.order_ts, orders_typed.order_date,
        orders_typed.amount, orders_typed.currency, orders_typed.status, orders_typed.country,
        orders_typed.channel, orders_typed.source_file_date, orders_typed.pipeline_run_id, orders_typed.loaded_at
    )""",
    "drop table orders_typed",
]

# How cleanse_conform evaluates each rule type of its step.
_HEADER_RULES = {"schema_validation"}
_RATIO_RULES = {"bad_record_ratio"}
_COUNT_RULES = {"source_to_target_count"}


def _bronze_parts(settings: Settings, order_date: date, s3: Any) -> list[str]:
    prefix = f"{reference.source_prefix(order_date)}part-"
    return sorted(o["Key"] for o in s3.list_objects_v2(Bucket=settings.bronze_bucket, Prefix=prefix).get("Contents", []))


def cleanse_conform(
    settings: Settings,
    order_date: date,
    dq: RuleEngine,
    *,
    links: Sequence[tuple[str, str]] = (),
    store: RedshiftDataStore | None = None,
    s3: Any = None,
) -> StepOutcome:
    """Load the day's bronze files into staging, check them, and merge the clean rows into silver.

    1. schema_validation on the part files' headers; a mismatch stops the step before COPY.
    2. COPY into staging.orders, then tag every row with the row rules it fails.
    3. bad_record_ratio; if too many rows are bad, the bad rows are quarantined and nothing is merged.
    4. One transaction: MERGE the clean rows into silver.orders, insert the bad rows into dq.bad_records.
    5. source_to_target_count: every staged row was inserted, updated or quarantined.

    Results are recorded (with `links` to the task's logs) whatever the outcome. The caller fails
    the task if outcome.blocked isn't empty.
    """
    store = store or settings.store()
    s3 = s3 or settings.s3()
    pipeline_run_id = dq.ref.pipeline_run_id
    rules = dq.step_rules()
    if not rules:
        log.warning("No data quality rules for %s.%s; run `warehouse.py load-rules`", dq.ref.pipeline_id, dq.ref.step_id)
    header_rules = [r for r in rules if r.rule_type in _HEADER_RULES]
    row_rules = [r for r in rules if r.scope == "row"]
    ratio_rules = [r for r in rules if r.rule_type in _RATIO_RULES]
    count_rules = [r for r in rules if r.rule_type in _COUNT_RULES]
    handled = {id(r) for r in header_rules + row_rules + ratio_rules + count_rules}
    results = [dq.error_result(r, ValueError(f"{r.rule_type} isn't evaluated by {dq.ref.step_id}"))
               for r in rules if id(r) not in handled]
    counts = {"staged": 0, "inserted": 0, "updated": 0, "rejected": 0}
    outcome = StepOutcome(counts, results)
    try:
        if header_rules:
            headers = read_csv_headers(s3, settings.bronze_bucket, _bronze_parts(settings, order_date, s3))
            results += [dq.check_headers(rule, headers) for rule in header_rules]
        if outcome.blocked:
            return outcome  # nothing is loaded from files that don't match the contract

        create_tables(store)
        refresh_countries(store)
        refresh_customers(settings, store)
        store.execute("truncate staging.orders")  # TRUNCATE commits immediately in Redshift
        store.execute(copy_statement(settings, order_date))
        staged = int(store.query("select count(*) as n from staging.orders")[0]["n"])
        if staged == 0:
            raise RuntimeError(f"COPY loaded no rows for {order_date}")
        counts["staged"] = staged

        row_check = dq.tag_rows(row_rules, source_table="staging.orders", checked_table=CHECKED_TABLE, key_column=KEY_COLUMN)
        results += row_check.results
        results += [dq.check_bad_ratio(rule, row_check) for rule in ratio_rules]
        counts["rejected"] = row_check.bad
        quarantine, quarantine_params = dq.quarantine_statement(
            CHECKED_TABLE, record_columns=reference.SOURCE_COLUMNS, key_column=KEY_COLUMN,
            source_table="staging.orders", target_table="silver.orders",
        )
        if outcome.blocked:
            # Too many bad rows: keep the evidence, load nothing.
            store.execute(quarantine, quarantine_params)
            return outcome

        params = [_param("order_date", order_date.isoformat()), _param("pipeline_run_id", pipeline_run_id)]
        updated = int(store.query(
            f"select count(*) as n from {CHECKED_TABLE} s join silver.orders o on o.order_id = s.order_id "
            "where s.failed_rules = ','"
        )[0]["n"])
        store.execute_batch(MERGE_STATEMENTS + [quarantine], params + quarantine_params)

        loaded = int(store.query(
            "select count(*) as n from silver.orders where pipeline_run_id = cast(:pipeline_run_id as varchar(500))",
            params[1:],
        )[0]["n"])
        quarantined = _quarantined(store, dq)
        counts.update(inserted=loaded - updated, updated=updated, rejected=quarantined)
        results += [
            dq.check_counts(rule, staged=staged, inserted=loaded - updated, updated=updated, quarantined=quarantined)
            for rule in count_rules
        ]
        log.info("cleanse_conform %s: %s", order_date, counts)
        return outcome
    finally:
        dq.record(results, links)


def _quarantined(store: RedshiftDataStore, dq: RuleEngine) -> int:
    rows = store.query(
        "select count(*) as n from dq.bad_records where pipeline_run_id = cast(:run as varchar(500)) "
        "and step_id = cast(:step as varchar(250)) and attempt = cast(:attempt as integer)",
        [_param("run", dq.ref.pipeline_run_id), _param("step", dq.ref.step_id), _param("attempt", dq.ref.attempt or 1)],
    )
    return int(rows[0]["n"])


# Step 3 --------------------------------------------------------------------------------


def audit_row_count(settings: Settings, order_date: date, store: RedshiftDataStore | None = None) -> int:
    """Rows dbt built in gold_audit.daily_sales for the date.

    Used when dbt doesn't report rows affected: dbt-redshift reports -1 for the run that first
    creates the incremental table.
    """
    store = store or settings.store()
    params = [_param("order_date", order_date.isoformat())]
    return int(store.query("select count(*) as n from gold_audit.daily_sales where order_date = cast(:order_date as date)", params)[0]["n"])


# Step 4 --------------------------------------------------------------------------------


def validate(dq: RuleEngine, *, links: Sequence[tuple[str, str]] = ()) -> StepOutcome:
    """Run the step's batch rules (on the run's gold_audit rows) and record the results."""
    results = dq.check_step()
    dq.record(results, links)
    return StepOutcome({"rules": len(results), "failed": sum(r.status in ("FAIL", "ERROR") for r in results)}, results)


def ai_validate(
    dq: RuleEngine,
    judge: BedrockJudge,
    *,
    dbt_models: dict[str, dict[str, Any]],
    transcripts: TranscriptStore | None = None,
    links: Sequence[tuple[str, str]] = (),
) -> StepOutcome:
    """Run the step's AI rules and record the results. AI problems are ERROR results, never exceptions.

    dbt_models: {model name: {"compiled_sql": ..., "docs": ...}} from the dbt step, for ai_logic_adherence.
    """
    results = AIValidator(dq, judge, transcripts=transcripts, context={"dbt_models": dbt_models}).run()
    dq.record(results, links)
    counts = {status.lower(): sum(r.status == status for r in results) for status in ("PASS", "WARN", "FAIL", "ERROR")}
    return StepOutcome({"rules": len(results), **counts}, results)


# Step 5 --------------------------------------------------------------------------------


def publish(settings: Settings, order_date: date, pipeline_run_id: str, store: RedshiftDataStore | None = None) -> int:
    """Replace the date's rows in gold.daily_sales with the checked rows from gold_audit."""
    store = store or settings.store()
    create_tables(store)
    params = [_param("order_date", order_date.isoformat())]
    rows = int(store.query("select count(*) as n from gold_audit.daily_sales where order_date = cast(:order_date as date)", params)[0]["n"])
    if rows == 0:
        raise RuntimeError(f"gold_audit.daily_sales has no rows for {order_date}; nothing to publish")
    store.execute_batch(
        [
            "delete from gold.daily_sales where order_date = cast(:order_date as date)",
            """insert into gold.daily_sales
               select order_date, country, currency, order_count, revenue, avg_order_value,
                      cast(:pipeline_run_id as varchar(500)), getdate()
               from gold_audit.daily_sales where order_date = cast(:order_date as date)""",
        ],
        params + [_param("pipeline_run_id", pipeline_run_id)],
    )
    return rows
