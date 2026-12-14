#!/usr/bin/env python3
"""Set up the obs schema in Redshift and load the job inventory and data quality rules.

Run from the repo root with the SDK installed (pip install -e sdk):

    python scripts/warehouse.py setup                # tables, views, roles, grants, QuickSight user
    python scripts/warehouse.py load-inventory       # config/inventory/*.yml -> obs.job_inventory
    python scripts/warehouse.py load-rules           # config/dq_rules/*.yml -> obs.dq_rules
    python scripts/warehouse.py validate-inventory   # offline check of both, no AWS calls

setup, load-inventory and load-rules connect as the Redshift admin through the Data API, using
the admin password Redshift manages in Secrets Manager. Resource names come from the
CloudFormation stack outputs. All commands are safe to re-run. Rules are checked against the
job inventory before anything is written, and a pipeline's rules replace its earlier rules.

The AWS profile, region and stack name come from deploy.env (see deploy.env.example);
--profile, --region and --stack-name override them.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import sys
from dataclasses import dataclass
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
SQL_DIR = REPO_ROOT / "sql"
INVENTORY_DIR = REPO_ROOT / "config" / "inventory"
RULES_DIR = REPO_ROOT / "config" / "dq_rules"
PIPELINE_ROLE = "obs_pipeline"
# Read-only role for the QuickSight dashboards: SELECT on the obs.dash_* views only.
READER_ROLE = "obs_reader"
sys.path.insert(0, str(REPO_ROOT / "scripts"))
_DB_USER = re.compile(r"^IAMR:[A-Za-z0-9+=,.@_-]+$", re.IGNORECASE)
_PLAIN_USER = re.compile(r"^[a-z_][a-z0-9_]{0,62}$")


@dataclass(frozen=True)
class StackInfo:
    workgroup: str
    database: str
    namespace: str
    execution_role_name: str
    # Secrets Manager secret ({"username", "password"}) of the QuickSight database user, if deployed.
    reader_secret_arn: str | None = None


def stack_info(session, stack_name: str) -> StackInfo:
    stack = session.client("cloudformation").describe_stacks(StackName=stack_name)["Stacks"][0]
    outputs = {output["OutputKey"]: output["OutputValue"] for output in stack.get("Outputs", [])}
    try:
        return StackInfo(
            workgroup=outputs["RedshiftWorkgroupName"],
            database=outputs["RedshiftDatabaseName"],
            namespace=outputs["RedshiftNamespaceName"],
            execution_role_name=outputs["MwaaExecutionRoleName"],
            reader_secret_arn=outputs.get("QuickSightReaderSecretArn"),
        )
    except KeyError as missing:
        raise SystemExit(f"Stack {stack_name} has no output {missing}; deploy the latest infra first") from None


def admin_store(session, info: StackInfo):
    from obs_sdk.store import RedshiftDataStore

    namespace = session.client("redshift-serverless").get_namespace(namespaceName=info.namespace)
    secret_arn = namespace["namespace"].get("adminPasswordSecretArn")
    if not secret_arn:
        raise SystemExit(f"Namespace {info.namespace} has no Redshift-managed admin secret")
    return RedshiftDataStore(
        workgroup=info.workgroup,
        database=info.database,
        secret_arn=secret_arn,
        client=session.client("redshift-data"),
        timeout_seconds=300,
    )


def aws_session(args: argparse.Namespace):
    import boto3

    from deploy_env import resolve

    settings = resolve()
    profile = args.profile or settings.get("AWS_PROFILE")
    region = args.region or settings.get("AWS_REGION")
    if not region:
        raise SystemExit("No AWS region: set AWS_REGION in deploy.env (copy deploy.env.example) or pass --region")
    stack_name = args.stack_name or settings["STACK_NAME"]
    print(f"AWS profile: {profile or '<default credential chain>'}  region: {region}  stack: {stack_name}")
    return boto3.Session(profile_name=profile, region_name=region), stack_name


def quote_identifier(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def apply_migrations(store) -> list[str]:
    """Apply sql/migrations files not yet recorded in obs.schema_migrations, each in one transaction."""
    from obs_sdk.sql_scripts import split_statements, stage_files

    applied = {row["version"] for row in store.query("select version from obs.schema_migrations")}
    newly_applied = []
    for path in stage_files(SQL_DIR, "migrations"):
        if path.stem in applied:
            continue
        statements = split_statements(path.read_text(encoding="utf-8"))
        statements.append("insert into obs.schema_migrations (version, applied_at) values (:p0, getdate())")
        store.execute_batch(statements, [{"name": "p0", "value": path.stem}])
        newly_applied.append(path.stem)
    return newly_applied


def ensure_reader_user(store, secret: dict) -> str:
    """Create (or update the password of) the QuickSight database user and grant it the reader role.

    The password is sent as an MD5 hash ("md5" + md5(password + username)), so the plain text
    never appears in SQL text or query history.
    """
    username, password = secret["username"], secret["password"]
    if not _PLAIN_USER.match(username):
        raise SystemExit(f"Unexpected QuickSight database user name {username!r}")
    hashed = "md5" + hashlib.md5((password + username).encode()).hexdigest()
    exists = store.query("select 1 from pg_user where usename = :p0", [{"name": "p0", "value": username}])
    store.execute(f"{'alter' if exists else 'create'} user {username} password '{hashed}'")
    store.execute(f"grant role {READER_ROLE} to {username}")
    # QuickSight's row-count probe then reads the empty stand-in (sql/ddl/050_dashboard_reader.sql).
    store.execute(f"alter user {username} set search_path to '$user', obs_reader_meta, pg_catalog")
    print(f"{'Updated' if exists else 'Created'} database user {username} with role {READER_ROLE}")
    return username


def setup(store, info: StackInfo, read_secret=None) -> int:
    from obs_sdk.sql_scripts import stage_statements

    statements = stage_statements(SQL_DIR, "ddl")
    store.execute_batch(statements)
    print(f"Applied sql/ddl: {len(statements)} statements")
    migrations = apply_migrations(store)
    print(f"Applied sql/migrations: {', '.join(migrations) if migrations else 'none pending'}")
    statements = stage_statements(SQL_DIR, "views")
    store.execute_batch(statements)
    print(f"Applied sql/views: {len(statements)} statements")

    for role in (PIPELINE_ROLE, READER_ROLE):
        if not store.query("select 1 from svv_roles where role_name = :p0", [{"name": "p0", "value": role}]):
            store.execute(f"create role {role}")
            print(f"Created database role {role}")
    grants = stage_statements(SQL_DIR, "grants")
    store.execute_batch(grants)
    print(f"Applied sql/grants: {len(grants)} statements")
    if info.reader_secret_arn and read_secret is not None:
        ensure_reader_user(store, read_secret(info.reader_secret_arn))

    # Redshift creates the "IAMR:<role name>" user the first time the MWAA role connects.
    expected_user = f"IAMR:{info.execution_role_name}"
    rows = store.query(
        "select usename from pg_user where lower(usename) = lower(:p0)", [{"name": "p0", "value": expected_user}]
    )
    if not rows:
        print(
            f"\nDatabase user {expected_user} doesn't exist yet. Trigger the obs_smoke_test DAG once "
            "(its first Redshift query creates the user), then run this setup again.",
            file=sys.stderr,
        )
        return 2
    db_user = rows[0]["usename"]
    if not _DB_USER.match(db_user):
        raise SystemExit(f"Unexpected database user name {db_user!r}")
    store.execute(f"grant role {PIPELINE_ROLE} to {quote_identifier(db_user)}")
    print(f"Granted {PIPELINE_ROLE} to {db_user}")
    return 0


def load_inventory(store) -> int:
    from obs_sdk.inventory import load_inventory_dir, sync_inventory

    pipelines = load_inventory_dir(INVENTORY_DIR)
    rows = sync_inventory(store, pipelines)
    print(f"Loaded {len(pipelines)} pipelines ({rows} steps) into obs.job_inventory")
    return 0


def _rules():
    """Rules by pipeline from config/dq_rules, checked against the job inventory's steps."""
    from obs_sdk.data_quality import load_rules_dir
    from obs_sdk.inventory import load_inventory_dir

    inventory = {p.pipeline_id: [s.step_id for s in p.steps] for p in load_inventory_dir(INVENTORY_DIR)}
    return load_rules_dir(RULES_DIR, inventory)


def load_rules(store) -> int:
    from obs_sdk.data_quality import sync_rules

    rules = _rules()
    rows = sync_rules(store, rules)
    print(f"Loaded {rows} rules for {len(rules)} pipelines into obs.dq_rules")
    return 0


def validate_inventory() -> int:
    from obs_sdk.inventory import load_inventory_dir

    pipelines = load_inventory_dir(INVENTORY_DIR)
    for pipeline in pipelines:
        print(f"OK {pipeline.pipeline_id}: {pipeline.business_name} ({len(pipeline.steps)} steps)")
    for pipeline_id, rules in _rules().items():
        steps = sorted({r.step_id for r in rules})
        print(f"OK rules {pipeline_id}: {len(rules)} rules on steps {', '.join(steps)}")
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("command", choices=["setup", "load-inventory", "load-rules", "validate-inventory"])
    parser.add_argument("--profile", help="AWS profile (default: AWS_PROFILE, then deploy.env)")
    parser.add_argument("--region", help="AWS region (default: AWS_REGION, then deploy.env)")
    parser.add_argument("--stack-name", help="CloudFormation stack (default: STACK_NAME, then deploy.env, then ObsPocStack)")
    args = parser.parse_args(argv)

    if args.command == "validate-inventory":
        return validate_inventory()
    session, stack_name = aws_session(args)
    info = stack_info(session, stack_name)
    store = admin_store(session, info)
    if args.command == "setup":
        secrets = session.client("secretsmanager")
        return setup(store, info, lambda arn: json.loads(secrets.get_secret_value(SecretId=arn)["SecretString"]))
    if args.command == "load-rules":
        return load_rules(store)
    return load_inventory(store)


if __name__ == "__main__":
    sys.exit(main())
