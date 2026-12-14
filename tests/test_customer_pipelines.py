"""The CRM generator, customer_dimension and customer_orders against fakes: S3 in memory, Redshift
as DuckDB. The customer universe is shrunk to 2,000 customers (20 signups a day) so the snapshot
and the SCD type 2 history stay small; the SQL and the rules are the real ones.
"""

from __future__ import annotations

import csv
import gzip
import io
import json
from datetime import date, datetime, timedelta, timezone

import jinja2
import pytest
from conftest import INVENTORY_DIR, REPO_ROOT
from test_orders_pipeline import FakeS3, PipelineStore

from customer_lib import dimension, facts, generator, reference
from obs_sdk.data_quality import RuleEngine, load_rules_dir, sync_rules
from obs_sdk.inventory import load_inventory_dir, sync_inventory
from obs_sdk.run_logging import EventType, RunEvent, RunLogger, StepRef
from orders_lib import pipeline as orders
from orders_lib.pipeline import Settings

DAY1, DAY2 = reference.CHANGES_START, reference.CHANGES_START + timedelta(days=1)
SETTINGS = Settings("us-east-2", "source-bucket", "bronze-bucket", "obs-poc", "analytics")
DIM_RUN = "manual__2026-12-06T06:00:00+00:00"
FACT_RUN = "manual__2026-12-06T07:00:00+00:00"
FCT_MODEL = REPO_ROOT / "dags/dbt/customer_dbt/models/gold/fct_customer_orders.sql"
CUSTOMERS = 2_000


@pytest.fixture(autouse=True)
def small_crm(monkeypatch):
    for module in (generator, reference):
        monkeypatch.setattr(module, "CUSTOMER_COUNT", CUSTOMERS)
        monkeypatch.setattr(module, "NEW_CUSTOMERS_PER_DAY", 20)
    generator._signup_ordinals.cache_clear()
    generator._snapshot_choices.cache_clear()
    yield
    generator._signup_ordinals.cache_clear()
    generator._snapshot_choices.cache_clear()


@pytest.fixture
def s3() -> FakeS3:
    return FakeS3()


@pytest.fixture
def store(s3) -> PipelineStore:
    store = PipelineStore(s3)
    inventory = load_inventory_dir(INVENTORY_DIR)
    sync_inventory(store, inventory)
    sync_rules(store, load_rules_dir(REPO_ROOT / "config" / "dq_rules", {p.pipeline_id: [s.step_id for s in p.steps] for p in inventory}))
    return store


def rows_of(body: bytes) -> list[dict[str, str]]:
    return list(csv.DictReader(io.StringIO(gzip.decompress(body).decode())))


def write_crm(s3: FakeS3, day: date, defects: dict | None = None) -> generator.ChangeStats:
    """The CRM snapshot (once) and the day's change file and manifest in the source bucket."""
    if ("source-bucket", reference.SNAPSHOT_KEY) not in s3.objects:
        buffer = io.BytesIO()
        generator.generate_snapshot(buffer)
        s3.put("source-bucket", reference.SNAPSHOT_KEY, buffer.getvalue())
    buffer = io.BytesIO()
    stats = generator.generate_changes(day, buffer, defects=generator.Defects.from_dict(defects))
    s3.put("source-bucket", reference.changes_key(day), buffer.getvalue())
    s3.put("source-bucket", reference.manifest_key(day), json.dumps({**stats.to_dict(), "business_date": day.isoformat()}).encode())
    return stats


def engine(store, pipeline_id: str, run_id: str, step: str, values: dict, attempt: int = 1) -> RuleEngine:
    return RuleEngine(store, StepRef(pipeline_id, run_id, step, attempt), run_values=values)


def dim_engine(store, day: date, step: str, attempt: int = 1) -> RuleEngine:
    return engine(store, "customer_dimension", DIM_RUN, step, {"business_date": day.isoformat()}, attempt)


def apply_day(store, s3, day: date, *, defects: dict | None = None, attempt: int = 1) -> orders.StepOutcome:
    """customer_dimension for one date: read, stage, build, validate and publish (if nothing blocks)."""
    write_crm(s3, day, defects)
    dimension.read_from_source(SETTINGS, day, s3=s3)
    staged = dimension.stage_changes(SETTINGS, day, dim_engine(store, day, "stage_changes", attempt), store=store, s3=s3)
    if staged.blocked:
        return staged
    dimension.build_dimension(SETTINGS, day, f"customer_dimension/{DIM_RUN}", store=store)
    checked = orders.validate(dim_engine(store, day, "validate", attempt))
    assert not checked.blocked, [(r.rule.rule_id, r.message) for r in checked.blocked]
    dimension.publish(SETTINGS, day, f"customer_dimension/{DIM_RUN}", store=store)
    return checked


def one(store, sql: str, params=()):
    return next(iter(store.query(sql, list(params))[0].values()))


def statuses(outcome) -> dict[str, str]:
    return {r.rule.rule_id: r.status for r in outcome.results}


# The CRM generator ----------------------------------------------------------------------------


def test_snapshot_matches_the_customers_orders_are_placed_by() -> None:
    from orders_lib import generator as orders_generator

    buffer = io.BytesIO()
    assert generator.generate_snapshot(buffer) == CUSTOMERS
    snapshot = rows_of(buffer.getvalue())
    assert list(snapshot[0]) == list(reference.SNAPSHOT_COLUMNS)
    base = io.BytesIO()
    orders_generator.generate_customers(base)
    known = {r["customer_id"]: r for r in rows_of(base.getvalue())[:CUSTOMERS]}
    assert all(known[r["customer_id"]]["country"] == r["country"] and known[r["customer_id"]]["signup_date"] == r["signup_date"]
               for r in snapshot), "same country and signup date as orders_lib's customers file"


def test_changes_are_deterministic_full_profiles_that_carry_earlier_changes() -> None:
    day1 = {r["customer_id"]: r for r in generator.changes(DAY1)}
    day2 = generator.changes(DAY2)
    assert generator.changes(DAY2) == day2
    assert 19 <= sum(r["change_type"] == "new" for r in day2) <= 21, "about 20 signups a day"
    assert 19 <= sum(r["change_type"] == "update" for r in day2) <= 21, "about 1% of 2,000 customers change"
    assert all(int(r["customer_id"][1:]) >= CUSTOMERS for r in day2 if r["change_type"] == "new")
    # A customer changed on both days keeps the first day's change unless the second overrides it.
    both = [(row, day1[row["customer_id"]]) for row in day2 if row["change_type"] == "update" and row["customer_id"] in day1]
    for row, before in both:
        assert sum(row[a] != before[a] for a in ("email", "segment", "loyalty_tier")) <= 1
    with pytest.raises(ValueError, match="before the CRM snapshot"):
        reference.parse_business_date((DAY1 - timedelta(days=1)).isoformat())


def test_defects_change_only_the_days_file() -> None:
    buffer = io.BytesIO()
    stats = generator.generate_changes(DAY1, buffer, defects=generator.Defects(duplicate=0.5, bad_email=0.1))
    rows = rows_of(buffer.getvalue())
    assert stats.rows == len(rows) == stats.new + stats.updates + stats.injected["duplicate"] and stats.injected["duplicate"] > 5
    assert sum("@" not in r["email"] for r in rows) >= stats.injected["bad_email"]
    assert generator.changes(DAY2) == generator.changes(DAY2), "history replays the clean changes"
    with pytest.raises(ValueError, match="Unknown defects"):
        generator.Defects.from_dict({"typo": 0.1})


# customer_dimension ---------------------------------------------------------------------------


def test_first_day_starts_from_the_snapshot_and_applies_the_changes(store, s3) -> None:
    stats = write_crm(s3, DAY1)
    copied = dimension.read_from_source(SETTINGS, DAY1, s3=s3)
    assert copied["snapshot_copied"] and copied["rows"] == stats.rows
    staged = dimension.stage_changes(SETTINGS, DAY1, dim_engine(store, DAY1, "stage_changes"), store=store, s3=s3)
    assert staged.counts == {"staged": stats.rows, "inserted": stats.rows, "updated": 0, "rejected": 0}
    assert set(statuses(staged).values()) == {"PASS"} and len(staged.results) == 11

    counts = dimension.build_dimension(SETTINGS, DAY1, f"customer_dimension/{DIM_RUN}", store=store)
    assert counts["from_snapshot"] == 1 and counts["new_customers"] == stats.new
    assert counts["customers"] == CUSTOMERS + stats.new
    assert counts["versions"] == CUSTOMERS + counts["new_versions"], "one version per customer, plus the day's new ones"
    assert counts["new_versions"] + counts["unchanged"] == stats.rows
    checked = orders.validate(dim_engine(store, DAY1, "validate"))
    assert set(statuses(checked).values()) == {"PASS"} and len(checked.results) == 7

    published = dimension.publish(SETTINGS, DAY1, f"customer_dimension/{DIM_RUN}", store=store)
    assert one(store, "select count(*) from gold.dim_customer") == published["versions"]
    assert one(store, "select count(*) from gold.dim_customer where is_current") == CUSTOMERS + stats.new
    (load,) = store.query("select * from gold.dim_customer_loads")
    assert str(load["business_date"])[:10] == DAY1.isoformat() and load["new_customers"] == stats.new


def test_a_changed_customer_gets_a_new_version_and_the_old_one_ends(store, s3) -> None:
    apply_day(store, s3, DAY1)
    apply_day(store, s3, DAY2)
    current = {r["customer_id"]: r for r in generator.changes(DAY1)}
    changed = next(r for r in generator.changes(DAY2) if r["change_type"] == "update"
                   and any(r[a] != (current.get(r["customer_id"]) or generator.snapshot_profile(int(r["customer_id"][1:])))[a]
                           for a in reference.TRACKED_ATTRIBUTES))
    versions = store.query("select * from gold.dim_customer where customer_id = :c order by valid_from",
                           [{"name": "c", "value": changed["customer_id"]}])
    assert len(versions) >= 2
    old, new = versions[-2], versions[-1]
    assert str(old["valid_to"])[:10] == str(new["valid_from"])[:10] == DAY2.isoformat()
    assert not old["is_current"] and new["is_current"] and new["change_type"] == "update"
    assert new["customer_sk"] == f"{changed['customer_id']}@{DAY2:%Y%m%d}"
    assert (new["segment"], new["loyalty_tier"], new["email"]) == (changed["segment"], changed["loyalty_tier"], changed["email"])
    assert one(store, "select count(*) from gold.dim_customer_loads") == 2


def test_rerunning_the_latest_day_gives_the_same_dimension(store, s3) -> None:
    apply_day(store, s3, DAY1)
    apply_day(store, s3, DAY2)
    before = store.query("select customer_sk, valid_from, valid_to, is_current from gold.dim_customer order by customer_sk")
    apply_day(store, s3, DAY2, attempt=2)
    after = store.query("select customer_sk, valid_from, valid_to, is_current from gold.dim_customer order by customer_sk")
    assert before == after


def test_an_earlier_day_cant_be_applied_after_a_later_one(store, s3) -> None:
    apply_day(store, s3, DAY1)
    apply_day(store, s3, DAY2)
    write_crm(s3, DAY1)
    with pytest.raises(dimension.DimensionOrderError, match=f"changes up to {DAY2}"):
        dimension.build_dimension(SETTINGS, DAY1, f"customer_dimension/{DIM_RUN}", store=store)


def test_duplicate_customer_rows_are_quarantined_and_block_the_day(store, s3) -> None:
    """Demo scenario: the CRM sends conflicting rows for some customers. Nothing is applied."""
    apply_day(store, s3, DAY1)
    stats = write_crm(s3, DAY2, defects={"duplicate": 0.25})
    outcome = apply_day(store, s3, DAY2, defects={"duplicate": 0.25})
    assert [r.rule.rule_id for r in outcome.blocked] == ["customer_changes_bad_record_ratio"]
    assert statuses(outcome)["customer_changes_one_per_customer"] == "WARN"
    assert outcome.counts["rejected"] == stats.injected["duplicate"]
    assert one(store, "select count(*) from dq.bad_records where pipeline_id = 'customer_dimension'") == stats.injected["duplicate"]
    assert one(store, "select count(*) from silver.customer_changes where business_date = cast(:d as date)",
               [{"name": "d", "value": DAY2.isoformat()}]) == 0
    assert one(store, "select count(*) from gold.dim_customer_loads") == 1, "the day isn't published"


def test_read_from_source_explains_a_missing_change_file(s3) -> None:
    with pytest.raises(orders.SourceNotReadyError, match="Run customer_source_generator for this date first"):
        dimension.read_from_source(SETTINGS, DAY1, s3=s3)


# customer_orders ------------------------------------------------------------------------------


def record_run(store, pipeline_id: str, run_id: str, day: date, status: str, minute: int = 0) -> None:
    started = datetime(2026, 12, 6, 6, minute, tzinfo=timezone.utc)
    ref = StepRef(pipeline_id, run_id)
    RunLogger(store, raise_errors=True).record_batch([
        RunEvent(ref, EventType.STARTED, event_ts=started, details={"run_date": day.isoformat()}),
        RunEvent(ref, EventType[status], event_ts=started + timedelta(minutes=1)),
    ], [])


def load_orders(store, day: date, per_customer: int = 2) -> int:
    """silver.orders for the day, placed by snapshot customers, and the day published in gold.daily_sales."""
    orders.create_tables(store)
    values = []
    for index in range(0, CUSTOMERS, 4):
        for n in range(per_customer):
            values.append(f"('O{day:%Y%m%d}{index:05d}{n}', 'C{index:07d}', timestamp '{day} 10:00:00', date '{day}', "
                          f"{10 + n}.50, 'USD', '{'cancelled' if n else 'placed'}', 'US', 'web', date '{day}', 'run', timestamp '{day} 11:00:00')")
    store.execute(f"insert into silver.orders values {', '.join(values)}")
    store.execute(f"insert into gold.daily_sales values (date '{day}', 'US', 'USD', 1, 1.00, 1.00, 'run', timestamp '{day} 11:00:00')")
    return len(values)


def build_fact(store, day: date, logic_bug: str = "none") -> None:
    """Render the dbt model and run it as dbt's table materialization would."""
    run_vars = {"order_date": day.isoformat(), "demo_logic_bug": logic_bug}
    body = jinja2.Environment().from_string(FCT_MODEL.read_text()).render(
        config=lambda **_: "", source=lambda schema, table: f"{schema}.{table}", var=lambda name, default=None: run_vars.get(name, default)
    )
    store.execute_batch(["drop table if exists gold_audit.fct_customer_orders",
                         f"create table gold_audit.fct_customer_orders as {body}"])


def fact_engine(store, day: date, step: str) -> RuleEngine:
    return engine(store, "customer_orders", FACT_RUN, step, {"order_date": day.isoformat()})


def test_check_upstream_names_each_upstream_that_isnt_ready(store, s3) -> None:
    with pytest.raises(facts.UpstreamNotReadyError) as missing:
        facts.check_upstream(SETTINGS, DAY2, store=store)
    assert "Daily Orders to Revenue (orders_pipeline) has no run" in str(missing.value)
    assert "Customer Dimension (customer_dimension) has no run" in str(missing.value)

    record_run(store, "orders_pipeline", "orders-1", DAY2, "SUCCESS")
    record_run(store, "customer_dimension", "dim-1", DAY2, "SUCCESS", minute=5)
    record_run(store, "customer_dimension", "dim-2", DAY2, "FAILED", minute=10)  # the latest run failed
    load_orders(store, DAY2)
    with pytest.raises(facts.UpstreamNotReadyError) as failed:
        facts.check_upstream(SETTINGS, DAY2, store=store)
    message = str(failed.value)
    assert "Customer Dimension's latest run for 2026-12-06 (dim-2) failed" in message and "Daily Orders" not in message

    record_run(store, "customer_dimension", "dim-3", DAY2, "SUCCESS", minute=20)
    with pytest.raises(facts.UpstreamNotReadyError, match=r"\(dim-3\) succeeded but published nothing"):
        facts.check_upstream(SETTINGS, DAY2, store=store)
    apply_day(store, s3, DAY1)
    apply_day(store, s3, DAY2)
    assert facts.check_upstream(SETTINGS, DAY2, store=store) == {"orders_pipeline": "orders-1", "customer_dimension": "dim-3"}


def test_fact_links_each_order_to_the_version_of_its_date_validates_and_publishes(store, s3) -> None:
    apply_day(store, s3, DAY1)
    apply_day(store, s3, DAY2)
    orders_loaded = load_orders(store, DAY2)
    build_fact(store, DAY2)
    assert facts.audit_row_count(SETTINGS, DAY2, store=store) == orders_loaded
    outcome = orders.validate(fact_engine(store, DAY2, "build.validate"))
    assert statuses(outcome) == dict.fromkeys(
        ["fct_customer_orders_every_order", "fct_customer_orders_one_row_per_order", "fct_customer_orders_reconciles",
         "fct_customer_orders_has_customer_version", "fct_customer_orders_version_valid_on_date"], "PASS")

    # An order of a customer who changed on the day gets the day's new version.
    versions = {r["customer_id"] for r in store.query("select customer_id from gold.dim_customer where valid_from = cast(:d as date)",
                                                      [{"name": "d", "value": DAY2.isoformat()}])}
    changed = {r["customer_id"]: r for r in generator.changes(DAY2) if r["change_type"] == "update" and r["customer_id"] in versions}
    rows = store.query("select customer_id, customer_sk, customer_segment from gold_audit.fct_customer_orders")
    linked = [r for r in rows if r["customer_id"] in changed]
    assert linked, "the test orders include customers who changed that day"
    assert all(r["customer_sk"] == f"{r['customer_id']}@{DAY2:%Y%m%d}" and r["customer_segment"] == changed[r["customer_id"]]["segment"]
               for r in linked)

    assert facts.publish(SETTINGS, DAY2, f"customer_orders/{FACT_RUN}", store=store) == orders_loaded
    facts.publish(SETTINGS, DAY2, f"customer_orders/{FACT_RUN}", store=store)
    assert one(store, "select count(*) from gold.fct_customer_orders") == orders_loaded, "publishing again replaces the date"


def test_the_strict_validity_bug_leaves_orders_without_a_customer_version(store, s3) -> None:
    """Demo scenario: the version join uses valid_from < order_date; the validate rule catches it."""
    apply_day(store, s3, DAY1)
    apply_day(store, s3, DAY2)
    load_orders(store, DAY2)
    build_fact(store, DAY2, logic_bug="strict_validity")
    outcome = orders.validate(fact_engine(store, DAY2, "build.validate"))
    (blocked,) = outcome.blocked
    assert blocked.rule.rule_id == "fct_customer_orders_has_customer_version" and blocked.rows_failed > 0
    assert statuses(outcome)["fct_customer_orders_reconciles"] == "PASS", "amounts still match; only the link is wrong"
