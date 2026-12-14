"""Steps of customer_dimension: the day's CRM changes into the customer dimension (SCD type 2).

    read_from_source   source bucket -> bronze (the day's change file; the snapshot once)
    stage_changes      bronze -> staging.customer_changes (COPY) -> row rules -> silver.customer_changes,
                       bad rows -> dq.bad_records
    build_dimension    gold.dim_customer + the day's changes -> gold_audit.dim_customer (the next state)
    validate           batch rules on gold_audit.dim_customer
    publish            gold_audit.dim_customer -> gold.dim_customer, and the date in gold.dim_customer_loads

A customer's version is valid from its business date (inclusive) to the next version's (exclusive).
A change whose tracked attributes equal the current version's makes no new version. Dates are
applied in order: a date can be re-run while it's the latest applied one (its versions are
rolled back first), but not after a later date.

All data processing runs in S3 or Redshift. Values go to Redshift as Data API parameters; bucket
names and the validated business date are the only values written into SQL text (COPY paths).
"""

from __future__ import annotations

import json
import logging
from collections.abc import Sequence
from datetime import date
from pathlib import Path
from typing import Any

from obs_sdk.data_quality import RuleEngine
from obs_sdk.data_quality.headers import read_csv_headers
from obs_sdk.sql_scripts import split_statements
from obs_sdk.store import RedshiftDataStore
from orders_lib import pipeline as orders
from orders_lib.pipeline import Settings, SourceNotReadyError, StepOutcome

from . import reference

log = logging.getLogger(__name__)

SQL_DIR = Path(__file__).resolve().parent / "sql"
CHECKED_TABLE = "staging.customer_changes_checked"
KEY_COLUMN = "customer_id"
_OPEN_END = f"cast('{reference.OPEN_END.isoformat()}' as date)"
_HASH = "md5({p}full_name || '|' || {p}email || '|' || {p}segment || '|' || {p}loyalty_tier || '|' || {p}country)"


class DimensionOrderError(RuntimeError):
    """The date can't be applied: changes of a later date are already in the dimension."""


def _param(name: str, value: Any) -> dict[str, str]:
    return {"name": name, "value": str(value)}


def create_tables(store: RedshiftDataStore) -> None:
    store.execute_batch(split_statements((SQL_DIR / "tables.sql").read_text()))


# Step 1 --------------------------------------------------------------------------------


def read_from_source(settings: Settings, day: date, s3: Any = None) -> dict[str, Any]:
    """Copy the day's change file and manifest (and the snapshot, if bronze lacks it) to bronze."""
    s3 = s3 or settings.s3()
    try:
        manifest = json.loads(s3.get_object(Bucket=settings.source_bucket, Key=reference.manifest_key(day))["Body"].read())
    except s3.exceptions.NoSuchKey:
        raise SourceNotReadyError(
            f"No complete customer changes for {day}: s3://{settings.source_bucket}/{reference.manifest_key(day)} "
            "is missing. Run customer_source_generator for this date first."
        ) from None
    keys = [reference.changes_key(day), reference.manifest_key(day)]
    if not s3.list_objects_v2(Bucket=settings.bronze_bucket, Prefix=reference.SNAPSHOT_KEY).get("Contents"):
        if not s3.list_objects_v2(Bucket=settings.source_bucket, Prefix=reference.SNAPSHOT_KEY).get("Contents"):
            raise SourceNotReadyError(
                f"s3://{settings.source_bucket}/{reference.SNAPSHOT_KEY} is missing. Run customer_source_generator first."
            )
        keys.append(reference.SNAPSHOT_KEY)
    for key in keys:
        s3.copy({"Bucket": settings.source_bucket, "Key": key}, settings.bronze_bucket, key)
    size = s3.head_object(Bucket=settings.bronze_bucket, Key=reference.changes_key(day))["ContentLength"]
    log.info("Copied %d files to s3://%s/%s", len(keys), settings.bronze_bucket, reference.changes_prefix(day))
    return {"rows": manifest["rows"], "new": manifest["new"], "updates": manifest["updates"], "bytes": size,
            "snapshot_copied": reference.SNAPSHOT_KEY in keys}


# Step 2 --------------------------------------------------------------------------------


def copy_statement(settings: Settings, day: date) -> str:
    columns = ", ".join(reference.CHANGE_COLUMNS)
    return (
        f"copy staging.customer_changes ({columns}) from 's3://{settings.bronze_bucket}/{reference.changes_key(day)}' "
        f"iam_role default format as csv gzip ignoreheader 1 emptyasnull blanksasnull region '{settings.region}'"
    )


# The row rules have already checked that values convert to these types, so the casts can't fail.
MERGE_STATEMENTS = [
    "delete from silver.customer_changes where business_date = cast(:business_date as date)",
    f"""insert into silver.customer_changes
    select
        cast(:business_date as date),
        s.customer_id, s.change_type, s.full_name, s.email, s.segment, s.loyalty_tier, s.country,
        s.signup_date::date, s.changed_at::timestamp,
        {_HASH.format(p='s.')},
        cast(:pipeline_run_id as varchar(500)),
        getdate()
    from {CHECKED_TABLE} s
    where s.failed_rules = ','""",
]

_HEADER_RULES = {"schema_validation"}
_RATIO_RULES = {"bad_record_ratio"}
_COUNT_RULES = {"source_to_target_count"}


def stage_changes(
    settings: Settings,
    day: date,
    dq: RuleEngine,
    *,
    links: Sequence[tuple[str, str]] = (),
    store: RedshiftDataStore | None = None,
    s3: Any = None,
) -> StepOutcome:
    """Load the day's change file into staging, check it, and keep the clean rows in silver.

    As orders_pipeline's cleanse_conform: the header against the contract, row rules (bad rows to
    dq.bad_records), the bad-row ratio, then one transaction that replaces the date's rows in
    silver.customer_changes and quarantines the bad ones. The caller fails the task if
    outcome.blocked isn't empty; nothing reaches silver then.
    """
    store = store or settings.store()
    s3 = s3 or settings.s3()
    rules = dq.step_rules()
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
            headers = read_csv_headers(s3, settings.bronze_bucket, [reference.changes_key(day)])
            results += [dq.check_headers(rule, headers) for rule in header_rules]
        if outcome.blocked:
            return outcome

        orders.create_tables(store)       # silver.countries, the reference for the country rule
        orders.refresh_countries(store)
        create_tables(store)
        store.execute("truncate staging.customer_changes")
        store.execute(copy_statement(settings, day))
        staged = int(store.query("select count(*) as n from staging.customer_changes")[0]["n"])
        if staged == 0:
            raise RuntimeError(f"COPY loaded no customer changes for {day}")
        counts["staged"] = staged

        row_check = dq.tag_rows(row_rules, source_table="staging.customer_changes", checked_table=CHECKED_TABLE,
                                key_column=KEY_COLUMN)
        results += row_check.results
        results += [dq.check_bad_ratio(rule, row_check) for rule in ratio_rules]
        quarantine, quarantine_params = dq.quarantine_statement(
            CHECKED_TABLE, record_columns=reference.CHANGE_COLUMNS, key_column=KEY_COLUMN,
            source_table="staging.customer_changes", target_table="silver.customer_changes",
        )
        if outcome.blocked:
            store.execute(quarantine, quarantine_params)  # keep the evidence, load nothing
            counts["rejected"] = row_check.bad
            return outcome

        params = [_param("business_date", day.isoformat()), _param("pipeline_run_id", dq.ref.pipeline_run_id)]
        store.execute_batch(MERGE_STATEMENTS + [quarantine], params + quarantine_params)
        loaded = int(store.query(
            "select count(*) as n from silver.customer_changes where business_date = cast(:business_date as date)", params[:1]
        )[0]["n"])
        counts.update(inserted=loaded, rejected=row_check.bad)
        results += [dq.check_counts(rule, staged=staged, inserted=loaded, updated=0, quarantined=row_check.bad)
                    for rule in count_rules]
        log.info("stage_changes %s: %s", day, counts)
        return outcome
    finally:
        dq.record(results, links)


# Step 3 --------------------------------------------------------------------------------

_DIM_COLUMNS = ("customer_sk, customer_id, full_name, email, segment, loyalty_tier, country, signup_date, valid_from, "
                "valid_to, is_current, change_type, attributes_hash, pipeline_run_id, loaded_at")

# The dimension's current state without the day's own versions, so re-running the latest date
# gives the same result: versions that start on the date go, versions it closed reopen.
_BASE_FROM_GOLD = f"""create temp table dim_base as
    select customer_sk, customer_id, full_name, email, segment, loyalty_tier, country, signup_date, valid_from,
           case when valid_to = cast(:business_date as date) then {_OPEN_END} else valid_to end as valid_to,
           case when valid_to = cast(:business_date as date) then true else is_current end as is_current,
           change_type, attributes_hash, pipeline_run_id, loaded_at
    from gold.dim_customer
    where valid_from <> cast(:business_date as date)"""

# The first run starts from the CRM snapshot: one version per customer, valid since signup.
_BASE_FROM_SNAPSHOT = f"""create temp table dim_base as
    select customer_id || '@' || to_char(signup_date, 'YYYYMMDD') as customer_sk, customer_id, full_name, email, segment,
           loyalty_tier, country, signup_date, signup_date as valid_from, {_OPEN_END} as valid_to, true as is_current,
           cast('snapshot' as varchar(10)) as change_type, {_HASH.format(p='')} as attributes_hash,
           cast(:pipeline_run_id as varchar(500)) as pipeline_run_id, getdate() as loaded_at
    from staging.customer_snapshot"""

APPLY_STATEMENTS = [
    # The day's changes that make a new version: new customers, and tracked attributes that changed.
    """create temp table dim_changed as
    select c.customer_id, c.full_name, c.email, c.segment, c.loyalty_tier, c.country, c.signup_date, c.attributes_hash,
           b.customer_sk as previous_sk
    from silver.customer_changes c
    left join dim_base b on b.customer_id = c.customer_id and b.is_current
    where c.business_date = cast(:business_date as date)
      and (b.customer_sk is null or b.attributes_hash <> c.attributes_hash)""",
    "delete from gold_audit.dim_customer",
    # Earlier versions; a changed customer's current version now ends on the date.
    f"""insert into gold_audit.dim_customer ({_DIM_COLUMNS})
    select b.customer_sk, b.customer_id, b.full_name, b.email, b.segment, b.loyalty_tier, b.country, b.signup_date,
           b.valid_from,
           case when x.previous_sk is null then b.valid_to else cast(:business_date as date) end,
           case when x.previous_sk is null then b.is_current else false end,
           b.change_type, b.attributes_hash, b.pipeline_run_id, b.loaded_at
    from dim_base b
    left join dim_changed x on x.previous_sk = b.customer_sk""",
    # The new versions, valid from the date.
    f"""insert into gold_audit.dim_customer ({_DIM_COLUMNS})
    select customer_id || '@' || to_char(cast(:business_date as date), 'YYYYMMDD'), customer_id, full_name, email, segment,
           loyalty_tier, country, signup_date, cast(:business_date as date), {_OPEN_END}, true,
           case when previous_sk is null then 'new' else 'update' end, attributes_hash,
           cast(:pipeline_run_id as varchar(500)), getdate()
    from dim_changed""",
    "drop table dim_changed",
    "drop table dim_base",
]


def snapshot_copy_statement(settings: Settings) -> str:
    columns = ", ".join(reference.SNAPSHOT_COLUMNS)
    return (
        f"copy staging.customer_snapshot ({columns}) from 's3://{settings.bronze_bucket}/{reference.SNAPSHOT_KEY}' "
        f"iam_role default format as csv gzip ignoreheader 1 region '{settings.region}'"
    )


def build_dimension(settings: Settings, day: date, pipeline_run_id: str, store: RedshiftDataStore | None = None) -> dict[str, int]:
    """Build the next state of the dimension in gold_audit.dim_customer. Returns its counts."""
    store = store or settings.store()
    create_tables(store)
    params = [_param("business_date", day.isoformat()), _param("pipeline_run_id", pipeline_run_id)]
    (state,) = store.query(
        "select count(*) as versions, max(case when change_type <> 'snapshot' then valid_from end) as latest from gold.dim_customer"
    )
    latest = state["latest"]
    if latest is not None and date.fromisoformat(str(latest)[:10]) > day:
        raise DimensionOrderError(
            f"gold.dim_customer already has customer changes up to {str(latest)[:10]}, so {day} can't be applied before "
            "them. Apply business dates in order; the latest applied date can be re-run."
        )
    first = int(state["versions"]) == 0
    if first:
        store.execute("truncate staging.customer_snapshot")
        store.execute(snapshot_copy_statement(settings))
    store.execute_batch([_BASE_FROM_SNAPSHOT if first else _BASE_FROM_GOLD, *APPLY_STATEMENTS], params)
    counts = audit_counts(store, day)
    log.info("build_dimension %s (%s): %s", day, "from the snapshot" if first else "from gold", counts)
    return {**counts, "from_snapshot": int(first)}


def audit_counts(store: RedshiftDataStore, day: date) -> dict[str, int]:
    params = [_param("business_date", day.isoformat())]
    (row,) = store.query(
        """select count(distinct customer_id) as customers, count(*) as versions,
                  sum(case when valid_from = cast(:business_date as date) and change_type = 'new' then 1 else 0 end) as new_customers,
                  sum(case when valid_from = cast(:business_date as date) then 1 else 0 end) as new_versions
           from gold_audit.dim_customer""",
        params,
    )
    changes = int(store.query(
        "select count(*) as n from silver.customer_changes where business_date = cast(:business_date as date)", params
    )[0]["n"])
    counts = {key: int(row[key] or 0) for key in ("customers", "versions", "new_customers", "new_versions")}
    return {**counts, "changes": changes, "unchanged": changes - counts["new_versions"]}


# Step 5 --------------------------------------------------------------------------------


def publish(settings: Settings, day: date, pipeline_run_id: str, store: RedshiftDataStore | None = None) -> dict[str, int]:
    """Replace gold.dim_customer with the checked gold_audit state and record the date as loaded."""
    store = store or settings.store()
    create_tables(store)
    counts = audit_counts(store, day)
    if counts["versions"] == 0:
        raise RuntimeError("gold_audit.dim_customer is empty; nothing to publish")
    params = [_param("business_date", day.isoformat()), _param("pipeline_run_id", pipeline_run_id)]
    params += [_param(key, counts[key]) for key in ("customers", "versions", "new_customers", "new_versions", "unchanged")]
    store.execute_batch(
        [
            "delete from gold.dim_customer",
            f"insert into gold.dim_customer ({_DIM_COLUMNS}) select {_DIM_COLUMNS} from gold_audit.dim_customer",
            "delete from gold.dim_customer_loads where business_date = cast(:business_date as date)",
            """insert into gold.dim_customer_loads
               values (cast(:business_date as date), cast(:customers as bigint), cast(:versions as bigint),
                       cast(:new_customers as bigint), cast(:new_versions as bigint), cast(:unchanged as bigint),
                       cast(:pipeline_run_id as varchar(500)), getdate())""",
        ],
        params,
    )
    return counts
