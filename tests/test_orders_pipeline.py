"""orders_pipeline steps against fakes: S3 in memory, Redshift as DuckDB (obs_sdk.testing).

DuckDBStore runs the repo's real DDL and translates the Redshift SQL with sqlglot (MERGE runs as
written), so these tests check the real statements: typing, store-local order dates, inserted vs
updated counts, idempotent re-runs, the data quality rules in config/dq_rules, bad records, and
that gold reconciles with silver. COPY reads the gzip CSV files from the fake S3 bucket, with
EMPTYASNULL, so a changed header reaches the rules as it would on AWS.
"""

from __future__ import annotations

import csv
import gzip
import io
import json
import re
from datetime import date

import jinja2
import pytest
from conftest import INVENTORY_DIR, REPO_ROOT, SQL_DIR

from obs_sdk.data_quality import RuleEngine, load_rules_dir, sync_rules
from obs_sdk.inventory import load_inventory_dir
from obs_sdk.run_logging import StepRef
from obs_sdk.testing import DuckDBStore
from orders_lib import generator, pipeline, reference

DAY = date(2026, 12, 1)
RUN_ID = "manual__2026-12-01T06:00:00+00:00"
RUN = f"orders_pipeline/{RUN_ID}"
SETTINGS = pipeline.Settings("us-east-2", "source-bucket", "bronze-bucket", "obs-poc", "analytics")
DBT_MODEL = REPO_ROOT / "dags/dbt/orders_dbt/models/gold/daily_sales.sql"
LINKS = [("airflow_ui", "https://ui/task"), ("cloudwatch", "https://cw/task")]


class FakeS3:
    class exceptions:
        class NoSuchKey(Exception):
            pass

    def __init__(self) -> None:
        self.objects: dict[tuple[str, str], bytes] = {}

    def put(self, bucket, key, body: bytes) -> None:
        self.objects[(bucket, key)] = body

    def get_object(self, Bucket, Key, Range=None):
        if (Bucket, Key) not in self.objects:
            raise self.exceptions.NoSuchKey()
        body = self.objects[(Bucket, Key)]
        if Range:
            start, end = map(int, Range.removeprefix("bytes=").split("-"))
            body = body[start : end + 1]
        return {"Body": io.BytesIO(body)}

    def list_objects_v2(self, Bucket, Prefix):
        return {"Contents": [{"Key": k} for (b, k) in sorted(self.objects) if b == Bucket and k.startswith(Prefix)]}

    def delete_objects(self, Bucket, Delete):
        for item in Delete["Objects"]:
            self.objects.pop((Bucket, item["Key"]), None)

    def copy(self, source, bucket, key):
        self.objects[(bucket, key)] = self.objects[(source["Bucket"], source["Key"])]

    def head_object(self, Bucket, Key):
        return {"ContentLength": len(self.objects[(Bucket, Key)])}


class PipelineStore(DuckDBStore):
    """DuckDBStore that runs COPY by reading the gzip CSV files from FakeS3."""

    def __init__(self, s3: FakeS3) -> None:
        super().__init__(SQL_DIR)
        self.s3 = s3

    def _run(self, sql, params):
        if not sql.lstrip().lower().startswith("copy "):
            return super()._run(sql, params)
        self.statements.append(sql)
        table, columns, bucket, prefix = re.match(r"\s*copy (\S+) \(([^)]*)\) from 's3://([^/]+)/([^']+)'", sql, re.I).groups()
        empty_as_null = "emptyasnull" in sql.lower()
        rows = []
        for (b, key), body in sorted(self.s3.objects.items()):
            if b == bucket and key.startswith(prefix):
                _, *data = csv.reader(io.StringIO(gzip.decompress(body).decode()))
                rows += [[(v or None) if empty_as_null else v for v in row] for row in data]
        if rows:
            names = [c.strip() for c in columns.split(",")]
            self._connection.executemany(
                f"insert into {table} ({', '.join(names)}) values ({', '.join('?' for _ in names)})", rows
            )
        return None


@pytest.fixture
def s3() -> FakeS3:
    return FakeS3()


@pytest.fixture
def store(s3) -> PipelineStore:
    store = PipelineStore(s3)
    inventory = {p.pipeline_id: [s.step_id for s in p.steps] for p in load_inventory_dir(INVENTORY_DIR)}
    sync_rules(store, load_rules_dir(REPO_ROOT / "config" / "dq_rules", inventory))
    return store


def write_extract(s3: FakeS3, rows: int = 3_000, parts: int = 2, defects: dict | None = None) -> dict:
    """The day's extract in the source bucket, and a customers file with the extract's known customers.

    Returns the injected defect counts.
    """
    injected: dict[str, int] = {}
    manifest_parts, customers = [], {}
    for part in range(parts):
        buffer = io.BytesIO()
        stats = generator.generate_part(DAY, part, rows // parts, buffer, defects=generator.Defects.from_dict(defects))
        for name, n in stats.injected.items():
            injected[name] = injected.get(name, 0) + n
        key = reference.part_key(DAY, part)
        s3.put("source-bucket", key, buffer.getvalue())
        manifest_parts.append({"key": key, "rows": rows // parts})
        _, *data = csv.reader(io.StringIO(gzip.decompress(buffer.getvalue()).decode()))
        customers.update({row[1]: row[6] for row in data if row[1].startswith("C")})
    s3.put("source-bucket", reference.manifest_key(DAY), json.dumps(
        {"rows": rows, "columns": list(reference.SOURCE_COLUMNS), "parts": manifest_parts}
    ).encode())
    text = "customer_id,country,signup_date\n" + "".join(f"{c},{country},2024-01-01\n" for c, country in sorted(customers.items()))
    s3.put("source-bucket", reference.CUSTOMERS_KEY, gzip.compress(text.encode()))
    return injected


def engine(store, step: str = "cleanse_conform", attempt: int = 1) -> RuleEngine:
    return RuleEngine(store, StepRef("orders_pipeline", RUN_ID, step, attempt), run_values={"order_date": DAY.isoformat()})


def cleanse(store, s3, attempt: int = 1) -> pipeline.StepOutcome:
    pipeline.read_from_source(SETTINGS, DAY, s3=s3)
    return pipeline.cleanse_conform(SETTINGS, DAY, engine(store, attempt=attempt), links=LINKS, store=store, s3=s3)


def build_daily_sales(store, logic_bug: str = "none") -> None:
    """Render the dbt model and run it as dbt's delete+insert would."""
    run_vars = {"order_date": DAY.isoformat(), "demo_logic_bug": logic_bug}
    body = jinja2.Environment().from_string(DBT_MODEL.read_text()).render(
        config=lambda **_: "", source=lambda schema, table: f"{schema}.{table}", var=lambda name, default=None: run_vars.get(name, default)
    )
    store.execute(f"create table if not exists gold_audit.daily_sales as select * from ({body}) where false")
    store.execute_batch(
        ["delete from gold_audit.daily_sales where order_date = cast(:d as date)", f"insert into gold_audit.daily_sales {body}"],
        [{"name": "d", "value": DAY.isoformat()}],
    )


def one(store, sql: str):
    return next(iter(store.query(sql)[0].values()))


def statuses(outcome: pipeline.StepOutcome) -> dict[str, str]:
    return {r.rule.rule_id: r.status for r in outcome.results}


# cleanse_conform ---------------------------------------------------------------------------


def test_clean_day_loads_every_row_and_records_passing_rules(store, s3) -> None:
    write_extract(s3)
    outcome = cleanse(store, s3)
    assert outcome.counts == {"staged": 3_000, "inserted": 3_000, "updated": 0, "rejected": 0}
    assert not outcome.blocked and set(statuses(outcome).values()) == {"PASS"}
    assert len(outcome.results) == 11, "every cleanse_conform rule in the rules file is evaluated"

    (silver,) = store.query("select count(*) as n, min(order_date) as lo, max(order_date) as hi, "
                            "count(distinct pipeline_run_id) as runs from silver.orders")
    assert silver == {"n": 3_000, "lo": DAY, "hi": DAY, "runs": 1}
    assert one(store, "select count(*) from silver.orders where channel is null") > 0, "empty channel becomes NULL"
    assert one(store, "select count(*) from dq.bad_records") == 0

    assert one(store, "select count(*) from obs.dq_stats where step_id = 'cleanse_conform'") == 11
    links = {r["log_type"]: r["n"] for r in store.query("select log_type, count(*) as n from obs.dq_logs group by 1")}
    assert links["airflow_ui"] == links["cloudwatch"] == 11 and links["redshift_query"] > 0


def test_rerunning_a_day_updates_instead_of_duplicating(store, s3) -> None:
    write_extract(s3)
    cleanse(store, s3)
    outcome = cleanse(store, s3, attempt=2)
    assert outcome.counts == {"staged": 3_000, "inserted": 0, "updated": 3_000, "rejected": 0}
    assert statuses(outcome)["orders_no_rows_lost"] == "PASS"
    assert one(store, "select count(*) from silver.orders") == 3_000


def test_bad_rows_are_quarantined_and_the_rest_load(store, s3) -> None:
    """Scenario 2: a few bad rows. They go to dq.bad_records; the run continues."""
    injected = write_extract(s3, defects={"null_customer": 0.01, "unknown_customer": 0.01, "negative_amount": 0.01,
                                          "duplicate": 0.005})
    outcome = cleanse(store, s3)
    counts = outcome.counts
    assert not outcome.blocked
    assert counts["staged"] == 3_000 + injected["duplicate"]
    assert counts["rejected"] > 0 and counts["inserted"] + counts["updated"] + counts["rejected"] == counts["staged"]
    assert one(store, "select count(*) from silver.orders") == counts["inserted"]
    assert one(store, "select count(*) from dq.bad_records") == counts["rejected"]

    failed = {r.rule.rule_id: r.rows_failed for r in outcome.results if r.rule.scope == "row" and r.rows_failed}
    assert failed["orders_required_fields"] >= injected["null_customer"]
    assert failed["orders_known_customer"] >= injected["unknown_customer"]
    assert failed["orders_amount_range"] >= injected["negative_amount"]
    assert failed["orders_unique_id"] == injected["duplicate"]
    assert {statuses(outcome)[rule] for rule in failed} == {"WARN"}
    assert statuses(outcome)["orders_bad_record_ratio"] == "PASS" and statuses(outcome)["orders_no_rows_lost"] == "PASS"

    # Nothing bad reached silver.
    assert one(store, "select count(*) from silver.orders where amount < 0") == 0
    assert one(store, "select count(*) from silver.orders o left join silver.customers c using (customer_id) "
                      "where c.customer_id is null") == 0
    assert one(store, "select count(*) from (select order_id from silver.orders group by 1 having count(*) > 1)") == 0
    (bad,) = store.query("select json_serialize(record) as record, json_serialize(failed_rule_ids) as rules, target_table "
                         "from dq.bad_records where record_key is not null and json_serialize(failed_rule_ids) "
                         "like '%orders_amount_range%' limit 1")
    assert json.loads(bad["record"])["amount"].startswith("-") and bad["target_table"] == "silver.orders"


def test_too_many_bad_rows_loads_nothing(store, s3) -> None:
    """Scenario 3: above the 5% limit the day isn't loaded, but the bad rows are kept as evidence."""
    write_extract(s3, defects={"unknown_status": 0.08})
    outcome = cleanse(store, s3)
    assert [r.rule.rule_id for r in outcome.blocked] == ["orders_bad_record_ratio"]
    assert outcome.blocked[0].message.endswith("the limit is 5%")
    assert one(store, "select count(*) from silver.orders") == 0, "silver is untouched"
    assert one(store, "select count(*) from dq.bad_records") == outcome.counts["rejected"] > 150
    assert one(store, "select status from obs.dq_stats where rule_id = 'orders_bad_record_ratio'") == "FAIL"


def test_renamed_column_stops_the_step_before_copy(store, s3) -> None:
    """Scenario 4: the files don't match the contract, so nothing is loaded."""
    write_extract(s3, defects={"renamed_columns": {"amount": "order_amount"}})
    outcome = cleanse(store, s3)
    (blocked,) = outcome.blocked
    assert blocked.rule.rule_id == "orders_schema" and blocked.status == "FAIL"
    assert blocked.details["missing"] == ["amount"] and blocked.details["unexpected"] == ["order_amount"]
    assert not any(s.lstrip().startswith("copy staging.orders") for s in store.statements)
    assert one(store, "select count(*) from obs.dq_stats") == 1


def test_copy_statement_reads_only_part_files_from_bronze() -> None:
    sql = pipeline.copy_statement(SETTINGS, DAY)
    assert "from 's3://bronze-bucket/orders/order_date=2026-12-01/part-'" in sql
    assert "iam_role default" in sql and "gzip" in sql and "ignoreheader 1" in sql and "emptyasnull" in sql
    assert "(order_id, customer_id, order_ts, amount, currency, status, country, channel)" in sql


# aggregate.validate and publish ------------------------------------------------------------


def test_gold_matches_silver_validates_and_publish_replaces_the_date(store, s3) -> None:
    write_extract(s3)
    cleanse(store, s3)
    build_daily_sales(store)
    assert pipeline.audit_row_count(SETTINGS, DAY, store=store) == len(reference.COUNTRIES)

    outcome = pipeline.validate(engine(store, "aggregate.validate"), links=LINKS)
    assert statuses(outcome) == {"daily_sales_keys_present": "PASS", "daily_sales_one_row_per_country": "PASS",
                                 "daily_sales_reconciles": "PASS", "daily_sales_revenue_not_negative": "PASS"}

    published = pipeline.publish(SETTINGS, DAY, RUN, store=store)
    assert published == len(reference.COUNTRIES)
    (gold,) = store.query("select sum(order_count) as orders, sum(revenue) as revenue from gold.daily_sales")
    (silver,) = store.query("select count(*) as orders, sum(amount) as revenue from silver.orders where status <> 'cancelled'")
    assert gold == silver
    (row,) = store.query("select * from gold.daily_sales where country = 'JP'")
    assert row["currency"] == "JPY" and row["pipeline_run_id"] == RUN
    assert row["avg_order_value"] == round(row["revenue"] / row["order_count"], 2)
    # Publishing again replaces the date instead of adding rows.
    pipeline.publish(SETTINGS, DAY, RUN, store=store)
    assert one(store, "select count(*) from gold.daily_sales") == len(reference.COUNTRIES)


def test_validate_blocks_gold_that_includes_cancelled_orders(store, s3) -> None:
    """Scenario 6: the model breaks the business definition; reconciliation with silver catches it."""
    write_extract(s3)
    cleanse(store, s3)
    build_daily_sales(store, logic_bug="include_cancelled")
    outcome = pipeline.validate(engine(store, "aggregate.validate"), links=LINKS)
    assert [r.rule.rule_id for r in outcome.blocked] == ["daily_sales_reconciles"]
    assert outcome.counts == {"rules": 4, "failed": 1}
    worst = outcome.blocked[0].details["worst_groups"]
    assert worst and all(g["target_0"] > g["source_0"] for g in worst), "gold revenue is too high"


def test_publish_refuses_an_empty_audit_table(store) -> None:
    pipeline.create_tables(store)
    store.execute("create table gold_audit.daily_sales (order_date date, country varchar, currency varchar, "
                  "order_count bigint, revenue decimal(18,2), avg_order_value decimal(18,2))")
    with pytest.raises(RuntimeError, match="nothing to publish"):
        pipeline.publish(SETTINGS, DAY, RUN, store=store)


# read_from_source --------------------------------------------------------------------------


def test_read_from_source_copies_the_listed_parts_and_customers_and_clears_old_bronze_files(s3) -> None:
    write_extract(s3, rows=3_000, parts=3)
    s3.put("bronze-bucket", reference.part_key(DAY, 9), b"stale")
    result = pipeline.read_from_source(SETTINGS, DAY, s3=s3)
    assert result["rows"] == 3_000 and result["files"] == 3
    bronze = sorted(k for (b, k) in s3.objects if b == "bronze-bucket")
    parts = [reference.part_key(DAY, i) for i in range(3)]
    assert bronze == sorted(parts + [reference.manifest_key(DAY), reference.CUSTOMERS_KEY])
    assert result["bytes"] == sum(len(s3.objects[("source-bucket", k)]) for k in parts), "bytes counts only the order files"


def test_read_from_source_explains_a_missing_extract(s3) -> None:
    with pytest.raises(pipeline.SourceNotReadyError, match="Run orders_source_generator for this date first"):
        pipeline.read_from_source(SETTINGS, DAY, s3=s3)
    write_extract(s3)
    del s3.objects[("source-bucket", reference.CUSTOMERS_KEY)]
    with pytest.raises(pipeline.SourceNotReadyError, match="customers.csv.gz is missing"):
        pipeline.read_from_source(SETTINGS, DAY, s3=s3)


# ai_validate -------------------------------------------------------------------------------


class FakeBedrock:
    def __init__(self) -> None:
        self.requests: list[dict] = []

    def converse(self, **request):
        self.requests.append(request)
        text = json.dumps({"verdict": "PASS", "confidence": 0.9, "summary": "Fine.", "findings": []})
        return {"output": {"message": {"content": [{"text": text}]}}, "stopReason": "end_turn", "usage": {}}


def test_ai_validate_sends_the_run_aggregates_and_the_model_sql(store, s3) -> None:
    from obs_sdk.ai import BedrockJudge
    from obs_sdk.integrations.dbt import model_docs
    from obs_sdk.inventory import sync_inventory

    sync_inventory(store, load_inventory_dir(INVENTORY_DIR))
    write_extract(s3, defects={"null_customer": 0.01})
    cleanse(store, s3)
    build_daily_sales(store, logic_bug="avg_per_customer")
    compiled = "select ... round(sum(amount) / nullif(count(distinct customer_id), 0), 2) as avg_order_value where order_date = '2026-12-01'"
    client = FakeBedrock()
    outcome = pipeline.ai_validate(
        engine(store, "ai_validate"), BedrockJudge("model-x", "us-east-2", client=client),
        dbt_models={"daily_sales": {"compiled_sql": compiled, "docs": model_docs(REPO_ROOT / "dags/dbt/orders_dbt", "daily_sales")}},
        links=LINKS,
    )
    assert statuses(outcome) == {"daily_sales_logic": "PASS", "orders_integrity": "PASS",
                                 "daily_sales_variance": "PASS", "orders_distribution_drift": "PASS"}
    assert outcome.counts == {"rules": 4, "pass": 4, "warn": 0, "fail": 0, "error": 0}
    # Variance and drift have no history yet, so only logic and integrity call the model.
    assert len(client.requests) == 2
    logic = next(r for r in client.requests if "daily_sales_logic" in json.dumps(r))
    facts = json.loads(logic["messages"][0]["content"][0]["text"].split("\n", 1)[1].rsplit("\n", 1)[0])
    assert "count(distinct customer_id)" in facts["transformation_sql"] and ":order_date" in facts["transformation_sql"]
    assert facts["model_docs.columns.avg_order_value"] == "revenue / order_count, rounded to 2 decimals."
    integrity = next(r for r in client.requests if "orders_integrity" in json.dumps(r))
    facts = json.loads(integrity["messages"][0]["content"][0]["text"].split("\n", 1)[1].rsplit("\n", 1)[0])
    assert facts["unexplained.staging_to_silver_loaded.rows"] == 0
    assert facts["diff.silver_not_cancelled_to_gold_audit.rows"] == 0
    assert one(store, "select count(*) from obs.dq_stats where step_id = 'ai_validate' and model_id = 'model-x'") == 4


def test_the_avg_per_customer_bug_keeps_totals_but_changes_avg_order_value(store, s3) -> None:
    write_extract(s3)
    cleanse(store, s3)
    build_daily_sales(store)
    good = {r["country"]: r for r in store.query("select * from gold_audit.daily_sales")}
    build_daily_sales(store, logic_bug="avg_per_customer")
    bad = {r["country"]: r for r in store.query("select * from gold_audit.daily_sales")}
    assert all(bad[c]["revenue"] == good[c]["revenue"] and bad[c]["order_count"] == good[c]["order_count"] for c in good)
    assert any(bad[c]["avg_order_value"] != good[c]["avg_order_value"] for c in good)
    outcome = pipeline.validate(engine(store, "aggregate.validate"))
    assert not outcome.blocked, "the deterministic rules can't see this bug"
