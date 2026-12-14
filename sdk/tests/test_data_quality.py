"""Data quality rules and engine, with the real SQL running on DuckDB."""

from __future__ import annotations

import gzip
import json
from pathlib import Path

import pytest
import yaml
from conftest import REPO_ROOT

from obs_sdk.data_quality import RuleEngine, RuleError, blocking, load_rules_dir, parse_rule_file, raise_if_blocking
from obs_sdk.data_quality.engine import DataQualityError
from obs_sdk.data_quality.headers import header_from_gzip_prefix
from obs_sdk.data_quality.sql import type_pattern
from obs_sdk.inventory import load_inventory_dir
from obs_sdk.run_logging import StepRef

RULES_FILE = REPO_ROOT / "config" / "dq_rules" / "orders_pipeline.yml"
RUN = "orders_pipeline/manual__2026-12-01T06:00:00+00:00"
CLEANSE = StepRef("orders_pipeline", "manual__2026-12-01T06:00:00+00:00", "cleanse_conform", 1)
VALIDATE = StepRef("orders_pipeline", "manual__2026-12-01T06:00:00+00:00", "aggregate.validate", 1)
COLUMNS = ["order_id", "customer_id", "order_ts", "amount", "currency", "status", "country", "channel"]
GOOD = ["O1", "C0000001", "2026-12-01 10:00:00", "12.50", "USD", "shipped", "US", "web"]


def row(**changes) -> list:
    values = dict(zip(COLUMNS, GOOD))
    values.update(changes)
    return [values[c] for c in COLUMNS]


@pytest.fixture
def store(duckdb_store):
    store = duckdb_store
    for ddl in [
        "create table staging.orders (" + ", ".join(f"{c} varchar(256)" for c in COLUMNS) + ")",
        "create table silver.customers (customer_id varchar(20), country char(2), signup_date date)",
        "create table silver.countries (country char(2), currency char(3), utc_offset_minutes integer)",
        "create table silver.orders (order_id varchar(36), order_date date, country char(2), amount decimal(14,2), status varchar(20))",
        "create table gold_audit.daily_sales (order_date date, country char(2), currency char(3), order_count bigint, revenue decimal(18,2))",
    ]:
        store.execute(ddl)
    store.insert_rows("silver.customers", [["C0000001", "US", "2024-01-01"], ["C0000002", "DE", "2024-01-01"]])
    store.insert_rows("silver.countries", [["US", "USD", -300], ["DE", "EUR", 60]])
    rules = load_rules_dir(REPO_ROOT / "config" / "dq_rules", _inventory())
    from obs_sdk.data_quality import sync_rules

    sync_rules(store, rules)
    return store


def _inventory() -> dict[str, list[str]]:
    return {p.pipeline_id: [s.step_id for s in p.steps] for p in load_inventory_dir(REPO_ROOT / "config" / "inventory")}


def engine(store, ref=CLEANSE) -> RuleEngine:
    return RuleEngine(store, ref, run_values={"order_date": "2026-12-01"})


# Rule files --------------------------------------------------------------------------------


def test_repo_rules_load_and_match_the_inventory() -> None:
    rules = load_rules_dir(REPO_ROOT / "config" / "dq_rules", _inventory())["orders_pipeline"]
    by_id = {r.rule_id: r for r in rules}
    assert by_id["orders_amount_range"].scope == "row" and by_id["orders_amount_range"].action == "quarantine"
    assert by_id["orders_bad_record_ratio"].scope == "batch" and by_id["orders_bad_record_ratio"].action == "fail"
    assert len({r.version for r in rules}) == len(rules)


def test_rule_file_errors_are_all_reported() -> None:
    data = yaml.safe_load(RULES_FILE.read_text())
    data["rules"] = [
        {"id": "Bad-ID", "step": "cleanse_conform", "table": "staging.orders", "type": "not_null", "name": "x"},
        {"id": "r2", "step": "cleanse_conform", "table": "staging.orders", "type": "value_range", "name": "x", "params": {"column": "amount"}},
        {"id": "r3", "step": "cleanse_conform", "table": "staging.orders", "type": "duplicate_key", "name": "x",
         "columns": ["order_id"], "params": {"order_by": "order_ts"}, "action": "keep"},
        {"id": "r4", "step": "nope", "table": "staging.orders", "type": "type_check", "name": "x", "action": "keep"},
        {"id": "r5", "step": "cleanse_conform", "table": "staging", "type": "wat", "name": "x", "colour": 1},
        {"id": "r2", "step": "cleanse_conform", "table": "staging.orders", "type": "bad_record_ratio", "name": "x", "params": {"max_pct": 500}},
    ]
    with pytest.raises(RuleError) as raised:
        parse_rule_file(data, source="rules.yml", inventory_steps=["cleanse_conform"])
    message = str(raised.value)
    for expected in ["id: lowercase", "columns: is required", "needs min, max or both", "duplicate_key must quarantine", "type_check must quarantine",
                     "step 'nope' isn't a step", "type: must be one of", "table: must be schema.table",
                     "unknown keys ['colour']", "max_pct", "'r2' is used more than once",
                     "type_check needs a schema_validation rule"]:
        assert expected in message, expected


@pytest.mark.parametrize(
    ("sql_type", "good", "bad"),
    [
        ("decimal(14,2)", ["12.50", "-3", "123456789012.5"], ["12,50", "1.234", "1e5", "abc", "1234567890123"]),
        ("timestamp", ["2026-12-01 10:00:00", "2026-12-01 23:59:59.123"], ["2026-13-01 10:00:00", "2026-12-01", "2026-12-01T10:00:00"]),
        ("date", ["2026-02-28"], ["2026-2-28", "28/02/2026"]),
        ("integer", ["42", "-7"], ["4.2", ""]),
    ],
)
def test_type_patterns(sql_type: str, good: list[str], bad: list[str]) -> None:
    import re

    pattern, _ = type_pattern(sql_type)
    assert all(re.search(pattern, value) for value in good)
    assert not any(re.search(pattern, value) for value in bad)


def test_header_from_a_partial_gzip_stream() -> None:
    data = gzip.compress(("order_id,customer_id\n" + "O1,C1\n" * 100_000).encode())
    assert header_from_gzip_prefix(data[:2048]) == ["order_id", "customer_id"]


# Row rules ---------------------------------------------------------------------------------


def test_row_rules_tag_quarantine_and_count_each_problem(store) -> None:
    rows = [
        row(order_id="O1"),
        row(order_id="O2", customer_id=None),                      # not_null
        row(order_id="O3", customer_id="X9999999"),                # unknown customer
        row(order_id="O4", amount="-5.00"),                        # value_range
        row(order_id="O5", amount="12,50"),                        # type_check (and not a number for range)
        row(order_id="O6", currency="usd"),                        # regex
        row(order_id="O7", status="refunded"),                     # accepted_values
        row(order_id="O8", country="ZZ"),                          # unknown country
        row(order_id="O9", order_ts="2026-12-01 09:00:00"),        # older copy of O10: quarantined
        row(order_id="O9", order_ts="2026-12-01 11:00:00"),
        row(order_id="O10", customer_id=None, amount="-1"),        # two problems, one bad row
    ]
    store.insert_rows("staging.orders", rows)
    dq = engine(store)
    row_rules = [r for r in dq.step_rules() if r.scope == "row"]
    check = dq.tag_rows(row_rules, source_table="staging.orders", checked_table="staging.orders_checked", key_column="order_id")

    assert (check.total, check.bad) == (11, 9)
    failed = {r.rule.rule_id: r.rows_failed for r in check.results}
    assert failed == {
        "orders_amount_range": 2, "orders_currency_format": 1, "orders_known_country": 1, "orders_known_customer": 1,
        "orders_required_fields": 2, "orders_status_values": 1, "orders_types": 1, "orders_unique_id": 1,
    }
    by_id = {r.rule.rule_id: r for r in check.results}
    assert by_id["orders_unique_id"].details["sample_keys"] == ["O9"]
    assert by_id["orders_required_fields"].status == "WARN" and not blocking(check.results)

    statement, params = dq.quarantine_statement("staging.orders_checked", record_columns=COLUMNS, key_column="order_id",
                                                source_table="staging.orders", target_table="silver.orders")
    store.execute(statement, params)
    bad = store.query("select record_key, json_serialize(record) as record, json_serialize(failed_rule_ids) as failed, "
                      "pipeline_run_id, status from dq.bad_records order by record_key")
    assert [b["record_key"] for b in bad] == ["O10", "O2", "O3", "O4", "O5", "O6", "O7", "O8", "O9"]
    assert store.query("select count(distinct bad_record_id) as n from dq.bad_records") == [{"n": 9}]
    o10 = bad[0]
    assert sorted(json.loads(o10["failed"])) == ["orders_amount_range", "orders_required_fields"]
    assert json.loads(o10["record"])["amount"] == "-1"
    assert o10["pipeline_run_id"] == RUN and o10["status"] == "new"
    (o9,) = [b for b in bad if b["record_key"] == "O9"]
    assert json.loads(o9["record"])["order_ts"] == "2026-12-01 09:00:00", "the older copy is quarantined"


def test_bad_record_ratio_and_row_accounting(store) -> None:
    store.insert_rows("staging.orders", [row(order_id=f"O{i}") for i in range(90)] + [row(order_id=f"B{i}", status="??") for i in range(10)])
    dq = engine(store)
    rules = {r.rule_id: r for r in dq.step_rules()}
    check = dq.tag_rows([r for r in rules.values() if r.scope == "row"], source_table="staging.orders",
                        checked_table="staging.orders_checked", key_column="order_id")
    ratio = dq.check_bad_ratio(rules["orders_bad_record_ratio"], check)
    assert ratio.status == "FAIL" and ratio.observed == "10.000%" and ratio.blocking

    counts = dq.check_counts(rules["orders_no_rows_lost"], staged=100, inserted=80, updated=10, quarantined=10)
    assert counts.status == "PASS"
    lost = dq.check_counts(rules["orders_no_rows_lost"], staged=100, inserted=80, updated=10, quarantined=5)
    assert lost.status == "FAIL" and lost.details["difference"] == 5
    with pytest.raises(DataQualityError, match="orders_bad_record_ratio FAIL"):
        raise_if_blocking([ratio, counts])


# Batch rules on gold_audit ------------------------------------------------------------------


def _gold(store, revenue_us="30.00", extra_rows=()):
    store.insert_rows("silver.orders", [
        ["O1", "2026-12-01", "US", "10.00", "shipped"], ["O2", "2026-12-01", "US", "20.00", "delivered"],
        ["O3", "2026-12-01", "US", "99.00", "cancelled"], ["O4", "2026-12-01", "DE", "5.00", "placed"],
        ["O5", "2026-11-30", "DE", "7.00", "placed"],
    ])
    store.insert_rows("gold_audit.daily_sales", [["2026-12-01", "US", "USD", 2, revenue_us], ["2026-12-01", "DE", "EUR", 1, "5.00"],
                                                 ["2026-11-30", "DE", "EUR", 99, "1.00"], *extra_rows])


def test_reconciliation_passes_when_gold_matches_silver(store) -> None:
    _gold(store)
    dq = engine(store, VALIDATE)
    results = {r.rule_id: dq.check_batch(r) for r in dq.step_rules()}
    assert {k: v.status for k, v in results.items()} == {
        "daily_sales_keys_present": "PASS", "daily_sales_one_row_per_country": "PASS",
        "daily_sales_reconciles": "PASS", "daily_sales_revenue_not_negative": "PASS",
    }
    assert results["daily_sales_reconciles"].details["totals"]["revenue"] == {"target": 35.0, "source": 35.0}
    assert results["daily_sales_reconciles"].rows_checked == 2, "only the run's date is checked"


def test_reconciliation_fails_when_cancelled_orders_are_included(store) -> None:
    _gold(store, revenue_us="129.00")
    dq = engine(store, VALIDATE)
    (rule,) = [r for r in dq.step_rules() if r.rule_id == "daily_sales_reconciles"]
    result = dq.check_batch(rule)
    assert result.status == "FAIL" and result.blocking
    assert result.message == "1 of 2 groups don't match silver.orders"
    (worst,) = result.details["worst_groups"]
    assert worst["country"] == "US" and worst["target_0"] == 129.0 and worst["source_0"] == 30.0


def test_duplicate_rows_in_gold_fail_the_uniqueness_rule(store) -> None:
    _gold(store, extra_rows=[["2026-12-01", "US", "USD", 2, "30.00"]])
    dq = engine(store, VALIDATE)
    (rule,) = [r for r in dq.step_rules() if r.rule_id == "daily_sales_one_row_per_country"]
    result = dq.check_batch(rule)
    assert (result.status, result.rows_failed, result.rows_checked) == ("FAIL", 1, 3)


def test_a_rule_that_cant_run_is_an_error_and_blocks(store) -> None:
    dq = engine(store, VALIDATE)
    (rule,) = [r for r in dq.step_rules() if r.rule_id == "daily_sales_reconciles"]
    store.execute("drop table silver.orders")
    result = dq.check_batch(rule)
    assert result.status == "ERROR" and result.blocking and "Couldn't evaluate" in result.message


def test_schema_validation_reports_missing_and_unexpected_columns(store) -> None:
    dq = engine(store)
    (rule,) = [r for r in dq.step_rules() if r.rule_type == "schema_validation"]
    renamed = COLUMNS.copy()
    renamed[3] = "order_amount"
    result = dq.check_headers(rule, {"part-00000.csv.gz": COLUMNS, "part-00001.csv.gz": renamed})
    assert result.status == "FAIL" and result.rows_failed == 1
    assert result.details["missing"] == ["amount"] and result.details["unexpected"] == ["order_amount"]
    assert dq.check_headers(rule, {"part-00000.csv.gz": [c.upper() for c in COLUMNS]}).status == "PASS"


def test_results_are_recorded_with_links(store) -> None:
    _gold(store)
    dq = engine(store, VALIDATE)
    results = [dq.check_batch(r) for r in dq.step_rules()]
    dq.record(results, [("airflow_ui", "https://ui/x"), ("cloudwatch", "https://cw/x")])
    stats = store.query("select rule_id, status, rule_version, rows_checked, json_serialize(details) as details "
                        "from obs.dq_stats order by rule_id")
    assert [s["rule_id"] for s in stats] == sorted(r.rule.rule_id for r in results)
    assert all(s["rule_version"] for s in stats)
    links = store.query("select log_type, count(*) as n from obs.dq_logs group by 1 order by 1")
    assert links == [{"log_type": "airflow_ui", "n": 4}, {"log_type": "cloudwatch", "n": 4}, {"log_type": "redshift_query", "n": 4}]


def test_check_step_runs_every_deterministic_rule_and_blocks_on_a_misplaced_one(store) -> None:
    import dataclasses

    _gold(store)
    dq = engine(store, VALIDATE)
    schema = next(r for r in dq.pipeline_rules() if r.rule_type == "schema_validation")
    dq.pipeline_rules().append(dataclasses.replace(schema, rule_id="misplaced", step_id="aggregate.validate"))
    results = {r.rule.rule_id: r for r in dq.check_step()}
    assert len(results) == 5 and results["daily_sales_reconciles"].status == "PASS"
    assert results["misplaced"].status == "ERROR" and results["misplaced"].blocking


def test_regex_patterns_are_escaped_literals(duckdb_store) -> None:
    from obs_sdk.data_quality.sql import regex_literal

    literal = regex_literal(r"^\d+'x$")
    assert literal == r"'^\\d+''x$'", "Redshift literals: backslashes and quotes doubled"
    assert duckdb_store.query(f"select '12''x' ~ {literal} as ok, '1a''x' ~ {literal} as bad") == [{"ok": True, "bad": False}]
