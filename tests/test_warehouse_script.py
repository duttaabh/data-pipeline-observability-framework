"""scripts/warehouse.py against a fake admin store (no AWS calls)."""

from __future__ import annotations

import importlib.util
import sys

import pytest
from conftest import REPO_ROOT

spec = importlib.util.spec_from_file_location("warehouse", REPO_ROOT / "scripts" / "warehouse.py")
warehouse = importlib.util.module_from_spec(spec)
sys.modules["warehouse"] = warehouse  # dataclasses look the module up while it loads
spec.loader.exec_module(warehouse)

INFO = warehouse.StackInfo(
    workgroup="obs-poc", database="analytics", namespace="obs-poc", execution_role_name="obs-poc-mwaa-execution"
)


class FakeStore:
    def __init__(self, *, role_exists: bool, db_user: str | None, applied_migrations=(), reader_exists: bool = False) -> None:
        self.role_exists = role_exists
        self.reader_exists = reader_exists
        self.db_user = db_user
        self.applied_migrations = list(applied_migrations)
        self.statements: list[str] = []
        self.batches: list[list[str]] = []

    def execute_batch(self, sqls, params=()):
        self.batches.append(list(sqls))

    def execute(self, sql, params=()):
        self.statements.append(sql)

    def query(self, sql, params=()):
        if "schema_migrations" in sql:
            return [{"version": v} for v in self.applied_migrations]
        if "svv_roles" in sql:
            return [{"?column?": 1}] if self.role_exists else []
        if "pg_user" in sql and params == [{"name": "p0", "value": "quicksight_reader"}]:
            return [{"?column?": 1}] if self.reader_exists else []
        if "pg_user" in sql:
            assert params == [{"name": "p0", "value": "IAMR:obs-poc-mwaa-execution"}]
            return [{"usename": self.db_user}] if self.db_user else []
        raise AssertionError(sql)


def test_setup_applies_sql_creates_role_and_grants_it_to_the_mwaa_user(capsys) -> None:
    store = FakeStore(role_exists=False, db_user="IAMR:obs-poc-mwaa-execution")
    assert warehouse.setup(store, INFO) == 0
    ddl, migration, views, grants = store.batches
    assert ddl[0] == "create schema if not exists obs"
    assert "create schema if not exists gold_audit" in ddl
    assert migration[0] == "alter table obs.run_events add column map_index integer"
    assert migration[-1].startswith("insert into obs.schema_migrations")
    assert any(s.startswith("create view obs.run_stats") for s in views)
    assert grants[0] == "grant usage on schema obs to role obs_pipeline"
    assert "grant usage, create on schema staging, silver, gold_audit, gold to role obs_pipeline" in grants
    assert "grant usage on schema obs, dq to role obs_reader" in grants
    assert store.statements == ["create role obs_pipeline", "create role obs_reader", 'grant role obs_pipeline to "IAMR:obs-poc-mwaa-execution"']


def test_setup_is_rerunnable_when_the_role_exists() -> None:
    store = FakeStore(role_exists=True, db_user="IAMR:obs-poc-mwaa-execution", applied_migrations=["001_run_events_map_index"])
    assert warehouse.setup(store, INFO) == 0
    assert len(store.batches) == 3, "applied migrations must not run again"
    assert store.statements == ['grant role obs_pipeline to "IAMR:obs-poc-mwaa-execution"']


def test_setup_asks_for_the_smoke_test_when_the_user_is_missing(capsys) -> None:
    store = FakeStore(role_exists=True, db_user=None)
    assert warehouse.setup(store, INFO) == 2
    assert "Trigger the obs_smoke_test DAG" in capsys.readouterr().err
    assert store.statements == []


def test_setup_refuses_an_unexpected_user_name() -> None:
    store = FakeStore(role_exists=True, db_user='IAMR:x" ; drop table obs.run_events; --')
    with pytest.raises(SystemExit, match="Unexpected database user name"):
        warehouse.setup(store, INFO)


def test_validate_inventory_reads_the_repo_files(capsys) -> None:
    assert warehouse.validate_inventory() == 0
    out = capsys.readouterr().out
    assert "OK obs_run_logging_demo: Run Logging Demo (3 steps)" in out
    assert "OK rules orders_pipeline: 19 rules on steps aggregate.validate, ai_validate, cleanse_conform" in out


def test_load_rules_replaces_each_pipelines_rules(capsys) -> None:
    from obs_sdk.testing import DuckDBStore

    store = DuckDBStore(REPO_ROOT / "sql")
    assert warehouse.load_rules(store) == 0
    assert warehouse.load_rules(store) == 0, "re-running replaces instead of adding rules"
    counts = {r["pipeline_id"]: r["n"] for r in store.query("select pipeline_id, count(*) as n from obs.dq_rules group by 1")}
    assert counts == {"orders_pipeline": 19, "customer_dimension": 19, "customer_orders": 7}
    assert "Loaded 45 rules for 3 pipelines into obs.dq_rules" in capsys.readouterr().out


def test_rules_for_a_step_missing_from_the_inventory_are_refused(tmp_path, monkeypatch) -> None:
    rules = (REPO_ROOT / "config" / "dq_rules" / "orders_pipeline.yml").read_text()
    (tmp_path / "orders_pipeline.yml").write_text(rules.replace("step: aggregate.validate", "step: aggregate.check", 1))
    monkeypatch.setattr(warehouse, "RULES_DIR", tmp_path)
    from obs_sdk.data_quality import RuleError

    with pytest.raises(RuleError, match="step 'aggregate.check' isn't a step of orders_pipeline"):
        warehouse.validate_inventory()


def test_setup_creates_the_quicksight_user_with_a_hashed_password(capsys) -> None:
    import dataclasses
    import hashlib

    info = dataclasses.replace(INFO, reader_secret_arn="arn:aws:secretsmanager:us-east-2:111122223333:secret:reader")
    secret = {"username": "quicksight_reader", "password": "S3cret-Pass"}
    store = FakeStore(role_exists=True, db_user="IAMR:obs-poc-mwaa-execution")
    assert warehouse.setup(store, info, lambda arn: secret) == 0
    expected = "md5" + hashlib.md5(b"S3cret-Passquicksight_reader").hexdigest()
    assert store.statements[:3] == [f"create user quicksight_reader password '{expected}'", "grant role obs_reader to quicksight_reader",
                                    "alter user quicksight_reader set search_path to '$user', obs_reader_meta, pg_catalog"]
    assert not any("S3cret-Pass" in s for s in store.statements), "the plain password never goes into SQL"

    rerun = FakeStore(role_exists=True, db_user="IAMR:obs-poc-mwaa-execution", reader_exists=True)
    warehouse.setup(rerun, info, lambda arn: secret)
    assert rerun.statements[0].startswith("alter user quicksight_reader password 'md5")


def test_setup_refuses_an_unexpected_quicksight_user_name() -> None:
    import dataclasses

    info = dataclasses.replace(INFO, reader_secret_arn="arn")
    store = FakeStore(role_exists=True, db_user="IAMR:obs-poc-mwaa-execution")
    with pytest.raises(SystemExit, match="Unexpected QuickSight database user name"):
        warehouse.setup(store, info, lambda arn: {"username": "x; drop table y", "password": "p"})
