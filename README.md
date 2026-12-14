# Data Pipeline Observability Framework (PoC)

Sample code for a shared run-logging and data quality framework for pipelines orchestrated by Amazon MWAA, with Redshift Serverless, open-source dbt, and Amazon Bedrock. The full design is in [docs/poc-plan.md](docs/poc-plan.md).

**Current status: all 7 phases are done, deployed and verified on AWS**: infrastructure, run logging with business names, the sample orders pipeline with dbt (10 million rows per day, 7-day backfill), deterministic data quality rules with a bad records table, AI checks with Amazon Bedrock (logic, integrity, variance, drift, and failure triage), a QuickSight dashboard, and the runbook. All 15 acceptance scenarios pass; see [docs/test-evidence.md](docs/test-evidence.md). Two more pipelines, a customer dimension (SCD type 2) and a customer orders fact that depends on it and on the orders pipeline, show the framework across several pipelines.

## How it fits together

**Data flow.** One run of the sample `orders_pipeline` DAG loads one day of orders (10 million rows by default). The MWAA tasks only orchestrate; the data moves through S3 and Redshift.

```mermaid
flowchart LR
    subgraph ingest["Ingest"]
        direction TB
        SRC[("S3 source bucket<br/>gzip CSV parts")] --> T1["1 read_from_source<br/>S3 server-side copy"] --> BRZ[("S3 bronze bucket")]
    end

    subgraph cleanse["Cleanse and conform"]
        direction TB
        T2["2 cleanse_conform<br/>COPY, row rules, MERGE"] --> SLV[("silver.orders")]
        T2 --> BAD[("dq.bad_records<br/>rows failing rules")]
    end

    subgraph aggregate["Aggregate, check, publish"]
        direction TB
        T3A["3a dbt_build<br/>dbt-core"] --> AUD[("gold_audit.daily_sales")]
        AUD --> T3B["3b validate<br/>deterministic rules"]
        T3B --> T4["4 ai_validate"]
        T4 <-->|"aggregates in,<br/>verdicts out"| BR["Amazon Bedrock<br/>Claude, on-demand"]
        T4 --> T5["5 publish<br/>only if no blocking failure"]
        T5 --> GLD[("gold.daily_sales")]
        T5 --> T6["6 ai_triage (teardown)<br/>likely cause of failures"]
        T6 <--> BR
    end

    BRZ --> T2
    SLV --> T3A
```

**Pipelines.** Seven DAGs, each in the job inventory with business names:

| DAG | Business name | What it does |
|---|---|---|
| `orders_source_generator` | Order Source System (simulated) | Writes a day of orders (gzip CSV parts) to the source bucket |
| `orders_pipeline` | Daily Orders to Revenue | Orders to `silver.orders` and `gold.daily_sales` (above) |
| `customer_source_generator` | CRM Source System (simulated) | Writes a day of customer changes (signups and profile changes) and, once, the customer snapshot |
| `customer_dimension` | Customer Dimension | Changes to `gold.dim_customer`, keeping history (SCD type 2): a changed segment, loyalty tier, email, name or country is a new version of the customer |
| `customer_orders` | Customer Orders | `gold.fct_customer_orders`: one row per order with the customer version current on the order's date (dbt). Checks first that both upstream pipelines published the date |
| `obs_smoke_test`, `obs_run_logging_demo` | Platform Connectivity Check, Run Logging Demo | Connectivity check and a run-logging demo with a retry and a failure |

`returns_pipeline` (Daily Returns and Refunds) is in the inventory with no DAG, so it shows as never run.

```mermaid
flowchart LR
    OG["Order Source System"] --> OP["Daily Orders to Revenue<br/>silver.orders, gold.daily_sales"]
    CG["CRM Source System"] --> CD["Customer Dimension<br/>gold.dim_customer (SCD 2)"]
    OP --> CO["Customer Orders<br/>gold.fct_customer_orders"]
    CD --> CO
```

**Observability.** Every task attempt and every rule evaluation is recorded in the `obs` schema in Redshift, with business names from the job inventory and links to the logs.

```mermaid
flowchart LR
    CFG["config/inventory/*.yml<br/>config/dq_rules/*.yml"] -->|"scripts/warehouse.py"| INV[("obs.job_inventory<br/>obs.dq_rules")]
    TASKS["Every task attempt<br/>(Airflow callbacks)"] -->|"obs_sdk"| RUNS[("obs.run_events<br/>obs.run_logs")]
    RULES["Rule-running steps"] -->|"obs_sdk"| DQ[("obs.dq_stats, obs.dq_logs<br/>dq.bad_records, obs.run_triage")]
    INV --> VIEWS["Views<br/>run_stats, pipeline_run_stats, ..."]
    RUNS --> VIEWS
    DQ --> VIEWS
    VIEWS --> QS["QuickSight (VPC connection,<br/>read-only user)<br/>Pipelines → Pipeline run →<br/>Data quality"]
    RUNS -.->|"log links"| LOGS["Airflow UI, CloudWatch,<br/>dbt logs and AI transcripts in S3"]
```

`ai_triage` is an Airflow teardown task: it runs after a failure too, and doesn't change the run's outcome.

**Dashboard.** One QuickSight dashboard on the `obs.dash_*` views (direct query, so it always shows the latest runs). It drills down in three sheets, so each shows one level at a time, and each starts with a row of stats for what's selected:

1. **Pipelines**: stats (pipelines, failed, with warnings, no run, SLA breaches, average run time, retries, AI findings, rows quarantined), then **What needs attention**: the pipelines whose run on the chosen date failed, warned or didn't run, one row per step to look at, with the problem and its details. Then every pipeline, worst first. Click a row to open the pipeline's run.
2. **Pipeline run**: stats (run duration, steps, failed and retried attempts, slowest step, rows read, written and rejected), the run, and its step attempts with the ones that need attention first, with Airflow, CloudWatch and dbt log links. Pick a step to see only it; click a step to open its data quality, or the run to open the run's.
3. **Data quality**: stats (rules evaluated, passed, warned, failed, AI checks and findings, rows failed and quarantined), the rule results (failures first), AI triage and quarantined rows, for every step or the one picked.

Every sheet has Run date and Pipeline pickers, and sheets 2 and 3 a Step picker that lists the chosen pipeline's steps. Opened directly, a sheet shows the latest run of every pipeline ("Latest", "All"). A date shows the latest run on that date. Tables show 100 rows a page.

![1. Pipelines](docs/images/dashboard-1-pipelines.png)

![2. Pipeline run](docs/images/dashboard-2-pipeline-run.png)

![3. Data quality](docs/images/dashboard-3-data-quality.png)

More detail:
- [docs/poc-plan.md](docs/poc-plan.md): design and build phases
- [docs/er-diagram.md](docs/er-diagram.md): tables and views in Redshift
- [docs/data-quality-rules.md](docs/data-quality-rules.md): every data quality rule and how rules are defined
- [docs/ai-validation.md](docs/ai-validation.md): the AI validator step
- [docs/runbook.md](docs/runbook.md): operations, the demo script, adding a pipeline, troubleshooting and removal
- [docs/test-evidence.md](docs/test-evidence.md): test results and scenario evidence from AWS, with screenshots

## Repository layout

```
infra/        AWS CDK app (Python): VPC, S3, Redshift Serverless, MWAA, IAM
sdk/          obs_sdk, the shared SDK (run logging, job inventory, data quality rules, AI checks); built into a wheel for MWAA
mwaa/         Files MWAA loads from S3 (startup.sh installs dbt on workers)
dags/         Airflow DAGs, their helper packages (orders_lib, customer_lib) and the dbt projects (dags/dbt/orders_dbt, customer_dbt)
config/       Job inventory YAML (business names for every DAG and task) and data quality rules YAML
sql/          Redshift DDL, views and grants for the obs schema
scripts/      cdk.sh, warehouse.py (schema setup, inventory and rules load), airflow_runs.py (trigger runs, backfill),
              dashboard.py (QuickSight dashboard), sync_dags.sh, and phases/ (one script per build phase)
tests/        DAG tests, run against Airflow 3.3.1 locally
docs/         Design, rules, AI validation, data model, runbook and test evidence (images/ holds screenshots)
```

## What gets deployed

| Resource | Details |
|---|---|
| VPC | 3 AZs (`<region>a`, `b`, `c` by default), public and private subnets, 1 NAT gateway, S3 gateway endpoint |
| S3 | MWAA bucket (versioned), source, bronze, artifacts. All private, encrypted, TLS-only |
| Redshift Serverless | Namespace and workgroup `obs-poc`, database `analytics`, 8 base RPUs scaling up to 16, private, reachable only from MWAA on port 5439 |
| MWAA | Environment `obs-poc`, Airflow 3.3.1, `mw1.small`. The startup script installs dbt-core 1.12.8 and dbt-redshift 1.11.2; `plugins.zip` and `requirements.txt` install `obs_sdk` |
| IAM | MWAA execution role `obs-poc-mwaa-execution`, limited to the PoC buckets, the Redshift workgroup, and the configured Bedrock model |
| QuickSight access | A QuickSight VPC connection in two private subnets (its security group may only reach Redshift on 5439), the IAM role QuickSight uses to manage it, and a Secrets Manager secret with a generated password for the read-only `quicksight_reader` database user. The data source, datasets and dashboard are created by `scripts/dashboard.py`. Skipped when `obs:quicksightEnabled` is `false` |

### Where to deploy: `deploy.env`

The AWS profile, region and stack name come from `deploy.env` at the repo root. It's git-ignored, so each person or account has their own:

```bash
cp deploy.env.example deploy.env
# then edit:
AWS_PROFILE=my-aws-profile
AWS_REGION=us-east-2
```

`scripts/cdk.sh`, `scripts/sync_dags.sh` and `scripts/warehouse.py` all read it. Its values win over `AWS_PROFILE` and `AWS_REGION` exported in your shell (with a note when they differ), so a shell set up for another account can't redirect a deploy. The CDK app also refuses to run if the active profile or region doesn't match `deploy.env`, so always run the CDK through `scripts/cdk.sh`. The Availability Zones default to `<region>a`, `b` and `c`; set `obs:availabilityZones` in `infra/cdk.json` if one of them isn't supported.

### Other settings

Everything else is in `infra/cdk.json` under `obs:*` and can be overridden with `-c`, for example `scripts/cdk.sh deploy -c obs:mwaaEnvironmentClass=mw1.micro`. Settings you're most likely to change:

| Setting | Default | Notes |
|---|---|---|
| `obs:redshiftBaseCapacity` | `8` | RPUs. 4, a multiple of 8 up to 512, or a multiple of 32 up to 1024 |
| `obs:redshiftMaxCapacity` | `16` | RPU ceiling for automatic scaling, to limit cost |
| `obs:ordersRowsPerDay` | `10000000` | Rows generated and loaded per daily run of the sample pipeline (Phase 3) |
| `obs:ordersBackfillDays` | `7` | Days backfilled before the demo scenarios, as the baseline for variance checks (Phase 3) |

Redshift accepts only one capacity change per update, so change base and max capacity in separate deploys. The two `orders` settings reach DAGs as Airflow configuration options, so changing them updates the MWAA environment (20 to 30 minutes).

`cdk synth` builds the `obs_sdk` wheel from `sdk/` (into `infra/build/`). The build is reproducible, so MWAA is only updated when the SDK changes. Each MWAA update takes 20 to 30 minutes.

## Prerequisites

- Python 3.12, Node.js, AWS CLI v2, and an AWS profile for the target account (signed in, if it uses IAM Identity Center).
- `deploy.env` created from `deploy.env.example`.
- CDK bootstrapped in the account and region: `scripts/cdk.sh bootstrap` (once per account and region).
- **Bedrock model access.** The default model is `us.anthropic.claude-sonnet-5-5` (US cross-Region inference profile). The first call to a third-party model in an account starts an AWS Marketplace subscription, which needs `aws-marketplace` permissions the MWAA role doesn't have. Before running the smoke test, invoke the model once as an admin, for example from the Bedrock console playground.
- **Bedrock model ID and region.** `us.anthropic.claude-sonnet-5-5` is a US inference profile and works from US regions. For a region in another geography, set `obs:bedrockModelId` to that geography's profile (for example `eu.anthropic.claude-sonnet-5-5`).
- **Availability Zones.** Redshift Serverless needs three subnets in three supported AZs. AZ names map to different physical zones in each account, so if the deploy reports an unsupported AZ, set `obs:availabilityZones` in `infra/cdk.json`.

## Deploy and set up

### Phase scripts

Each build phase has a script that runs its steps in order, so the PoC can be set up and demonstrated one phase at a time. The numbered steps below are what they run, with more detail.

| Phase | Script | What it does | Takes |
|---|---|---|---|
| 1. Infrastructure | `scripts/phases/phase1-infrastructure.sh [--bootstrap]` | Creates the Python and Node.js environments if missing, runs the template tests, deploys the stack, runs the smoke test | 30 to 45 min |
| 2. Inventory and run logging | `scripts/phases/phase2-run-logging.sh` | Schema, roles and grants; loads the job inventory and rules; runs the run-logging demo with and without a failure (scenario 12) | 5 min |
| 3. Sample pipeline | `scripts/phases/phase3-orders.sh [--days N] [--end-date D] [--rows N]` | Backfills days of orders through `orders_pipeline` (the AI checks' history) | about 7 min a day |
| 4. Deterministic rules | `scripts/phases/phase4-data-quality.sh [scenarios]` | Scenarios 1, 2, 3, 4 and 6 | about 40 min |
| 5. AI checks | `scripts/phases/phase5-ai-checks.sh [scenarios]` | Scenarios 7, 10, 11, 5, 8 and 9; scenario 10 sets an AI rule to `error` and puts it back | about 50 min |
| 6. Dashboard | `scripts/phases/phase6-dashboard.sh` | The QuickSight database user, data source, datasets and dashboard; prints its URL | 5 min |
| 8. More pipelines | `scripts/phases/phase8-customers.sh [--start-date D] [--end-date D] [--skip-scenarios]` | Customer dimension and customer orders for every date, then scenarios 15 and 14 | about 4 min a date |

Phase 7 is the documentation, so it has no script. Every script takes `--dry-run` (print the commands without running them) and `--help`. It checks the AWS credentials first, prints each command as it runs it, and ends with a summary of the runs that ended as expected and the ones to check. A scenario that's meant to fail doesn't stop the script. The scenario days follow `SCENARIO_START` (default 2026-12-12, the PoC's dates; set it to the day after your phase 3 backfill), for example `SCENARIO_START=2027-01-10 scripts/phases/phase4-data-quality.sh 3 6`. The scripts use the SDK virtualenv (`sdk/.venv`, or the one that's active, or `$PYTHON`).

### Step by step

1. Deploy the stack:

   ```bash
   cd infra
   python3.12 -m venv .venv && source .venv/bin/activate
   pip install -r requirements-dev.txt
   npm install                 # installs the pinned CDK CLI
   pytest -q tests             # template assertions, no AWS calls
   cd ..
   scripts/cdk.sh diff         # review what will be created
   scripts/cdk.sh deploy       # MWAA creation takes about 30 minutes
   ```

   The stack outputs include the MWAA web UI URL and all resource names.

2. Run the smoke test. Open the MWAA web UI (output `MwaaWebserverUrl`; you sign in through the AWS console) and trigger the `obs_smoke_test` DAG. All three tasks should succeed:
   - `redshift_data_api` queries Redshift through the Data API. Its first query also makes Redshift create the database user `IAMR:obs-poc-mwaa-execution`, which step 3 needs.
   - `dbt_debug` runs `dbt parse` and `dbt debug --connection` against Redshift.
   - `bedrock_converse` makes one Converse call to the configured model.

3. Create the `obs` schema and load the job inventory and the data quality rules. From the repo root, in a virtualenv with the SDK installed (`pip install -e sdk`). The script uses the profile and region from `deploy.env`:

   ```bash
   python scripts/warehouse.py setup                # tables, views, obs_pipeline role, grants
   python scripts/warehouse.py load-inventory       # config/inventory/*.yml -> obs.job_inventory
   python scripts/warehouse.py load-rules           # config/dq_rules/*.yml -> obs.dq_rules
   python scripts/warehouse.py validate-inventory   # offline check of both, no AWS calls
   ```

   These commands connect as the Redshift admin, using the admin password Redshift manages in Secrets Manager, so they need `secretsmanager:GetSecretValue` on that secret. All are safe to re-run. Run `load-inventory` again after editing any inventory file, and `load-rules` after editing any rules file; rule changes need no DAG change or deploy.

4. Trigger the `obs_run_logging_demo` DAG, once as is and once with `fail_publish` set to `true`. Then check the results in Redshift (for example in Query Editor v2):

   ```sql
   select step_business_name, attempt, status, duration_seconds, records_inserted,
          records_rejected, error_message, airflow_log_url, cloudwatch_log_url
   from obs.run_stats
   where pipeline_id = 'obs_run_logging_demo'
   order by start_ts, attempt;

   select pipeline_business_name, run_id, status, duration_seconds, retried_attempts, failed_attempts
   from obs.pipeline_run_stats;
   ```

   Expected: `transform_orders` has an `UP_FOR_RETRY` attempt followed by a `SUCCESS` attempt, the first run is `SUCCESS`, and the second run is `FAILED` with `publish_orders` failed. Each attempt has links to its log in the Airflow UI and in CloudWatch.

5. Load orders (Phase 3). From the repo root, in the same virtualenv:

   ```bash
   # One day: generate the extract, then load it
   python scripts/airflow_runs.py trigger orders_source_generator --conf '{"order_date": "2026-12-11"}' --wait
   python scripts/airflow_runs.py trigger orders_pipeline --conf '{"order_date": "2026-12-11"}' --wait

   # The 7-day backfill (obs:ordersBackfillDays), oldest day first, 10 million rows per day
   python scripts/airflow_runs.py backfill-orders
   ```

   `trigger` and `backfill-orders` use MWAA's REST API with your AWS credentials, so no Airflow login is needed. Add `"rows": 100000` to the generator's conf, or `--rows 100000` to the backfill, for a quick small run. Results are in `obs.run_stats` (each step, plus the dbt model as its own row with links to `dbt.log` in S3) and `gold.daily_sales`.

6. Data quality demo (Phase 4). Each scenario generates a day with known problems, then loads it. The rules are in `config/dq_rules/orders_pipeline.yml` and described in [docs/data-quality-rules.md](docs/data-quality-rules.md).

   ```bash
   # Scenario 2: a few bad rows. They go to dq.bad_records; the rest load and the run succeeds.
   python scripts/airflow_runs.py trigger orders_source_generator --wait --conf \
     '{"order_date": "2026-12-13", "defects": {"null_customer": 0.005, "unknown_customer": 0.005, "negative_amount": 0.005, "duplicate": 0.002}}'
   python scripts/airflow_runs.py trigger orders_pipeline --wait --conf '{"order_date": "2026-12-13"}'

   # Scenario 3: more than 5% bad rows. cleanse_conform fails without a retry; silver is untouched.
   #   generator defects: {"unknown_status": 0.04, "bad_currency": 0.03}
   # Scenario 4: a renamed column. Fails on the file headers before anything is loaded.
   #   generator defects: {"renamed_columns": {"amount": "order_amount"}}
   # Scenario 6: a dbt logic bug. aggregate.validate fails and publish doesn't run.
   python scripts/airflow_runs.py trigger orders_pipeline --wait --conf '{"order_date": "2026-12-12", "demo_logic_bug": "include_cancelled"}'
   ```

   Then check the results:

   ```sql
   select step_id, rule_id, status, rows_failed, message
   from obs.dq_stats where pipeline_run_id = '<pipeline_run_id>' order by step_id, rule_id;

   select json_serialize(failed_rule_ids) as rules, count(*)
   from dq.bad_records where pipeline_run_id = '<pipeline_run_id>' group by 1 order by 2 desc;
   ```

   `obs.dq_logs` links each result to the task's Airflow UI and CloudWatch logs and to the Redshift query that produced it.

7. AI checks demo (Phase 5). Every run of `orders_pipeline` also runs the four AI rules in `ai_validate` and, if something failed or warned, `ai_triage`. Design: [docs/ai-validation.md](docs/ai-validation.md).

   ```bash
   # Scenario 5: volume drop (3 million rows instead of 10). daily_sales_variance warns; the run publishes.
   python scripts/airflow_runs.py trigger orders_source_generator --wait --conf '{"order_date": "2026-12-17", "rows": 3000000}'
   python scripts/airflow_runs.py trigger orders_pipeline --wait --conf '{"order_date": "2026-12-17"}'

   # Scenario 7: a logic bug the totals don't show (avg_order_value per customer). The logic check flags it.
   python scripts/airflow_runs.py trigger orders_pipeline --wait --conf '{"order_date": "2026-12-16", "demo_logic_bug": "avg_per_customer"}'
   # Scenario 8: one country's amounts in cents.   generator defects: {"cents_country": "GB"}
   # Scenario 9: bad rows from one country only.    generator defects: {"null_customer": 0.03, "defect_country": "BR"}
   # Scenario 11: Bedrock fails. The AI checks record ERROR and the run carries on.
   python scripts/airflow_runs.py trigger orders_pipeline --wait --conf '{"order_date": "2026-12-16", "demo_ai_error": true}'
   ```

   Scenario 10 (an AI rule that blocks publish): set `severity: error` on `daily_sales_logic` in `config/dq_rules/orders_pipeline.yml`, run `warehouse.py load-rules`, and repeat scenario 7. Then set it back and load the rules again.

   ```sql
   select rule_id, status, ai_verdict, ai_confidence, cached, ai_summary
   from obs.dq_stats where pipeline_run_id = '<pipeline_run_id>' and category = 'ai';

   select run_outcome, category, likely_cause, summary, json_serialize(suggested_actions)
   from obs.run_triage where pipeline_run_id = '<pipeline_run_id>';
   ```

8. Dashboard (Phase 6). The stack creates a QuickSight VPC connection to Redshift and the secret of a read-only database user; `warehouse.py setup` creates that user (it can read only the `obs.dash_*` views). Then create the dashboard:

   ```bash
   python scripts/warehouse.py setup             # again, after the deploy: creates the QuickSight database user
   python scripts/dashboard.py apply             # data source, 9 datasets and the dashboard (safe to re-run)
   python scripts/airflow_runs.py record-run-params   # once, for runs made before obs_sdk recorded run parameters
   ```

   `apply` prints the dashboard URL and shares the dashboard with your QuickSight user (the one for your AWS identity; add `--user <name>` for others). It needs QuickSight Enterprise in the account; set `obs:quicksightEnabled` to `false` in `infra/cdk.json` where there is none. Each run's business date ("Run date") comes from its `run_date`, `business_date` or `order_date` parameter.

9. Customer pipelines. Build the customer dimension one business date at a time from 2026-12-05 (the CRM snapshot's date), then the customer orders fact for each date:

   ```bash
   python scripts/airflow_runs.py backfill-customers --start-date 2026-12-05 --end-date 2026-12-19
   ```

   A date whose `orders_pipeline` run failed (2026-12-14 and 2026-12-15, scenarios 3 and 4) fails `customer_orders`' `check_upstream` step, which names the upstream run. Two demo scenarios:

   ```bash
   # Scenario 14: the CRM sends conflicting rows for 10% of the day's customers. They're quarantined, the
   # bad-row limit (2%) stops the day, and customer_orders for that date then fails its upstream check.
   python scripts/airflow_runs.py trigger customer_source_generator --wait --conf '{"business_date": "2026-12-19", "defects": {"duplicate": 0.1}}'
   python scripts/airflow_runs.py trigger customer_dimension --wait --conf '{"business_date": "2026-12-19"}'
   python scripts/airflow_runs.py trigger customer_orders --wait --conf '{"order_date": "2026-12-19"}'

   # Scenario 15: a logic bug in the fact's version join (valid_from < order_date). Orders of customers who
   # changed that day get no customer version; build.validate fails and publish doesn't run.
   python scripts/airflow_runs.py trigger customer_orders --wait --conf '{"order_date": "2026-12-18", "demo_logic_bug": "strict_validity"}'
   ```

After changing DAGs or the dbt project, run `scripts/sync_dags.sh` to upload them without a full deploy. Changes to `mwaa/startup.sh` or `sdk/` need `scripts/cdk.sh deploy`.

## Instrumenting a DAG

```python
from obs_sdk.integrations.airflow import dag_callbacks, log_metrics, task_callbacks

@dag(dag_id="my_pipeline", default_args={**task_callbacks(), "retries": 1}, **dag_callbacks())
def my_pipeline():
    @task
    def load():
        ...
        log_metrics(records_inserted=980, records_rejected=20)
```

Then add `config/inventory/my_pipeline.yml` with business names for the pipeline and each task (see the existing files). The DAG tests fail if a DAG or task is missing from the inventory.

## Local tests

Three test suites, each in its own virtualenv. None of them call AWS.

```bash
# Infrastructure: template assertions and the reproducible SDK build (from infra/)
pytest -q tests

# SDK: Data API store (stubbed), inventory loader, callbacks, data quality rules, and the obs views on DuckDB (from sdk/)
pip install -e ".[test]" && pytest -q

# DAGs against Airflow 3.3.1, including dag.test() runs of the demo DAG (from the repo root)
pip install -r requirements-dev.txt && pytest -q tests
```

The SDK and DAG tests run the real `sql/` DDL and views on DuckDB (translated from Redshift SQL with sqlglot), so they check what the dashboard views will return.

## Cost and teardown

- MWAA bills every hour the environment exists, even when no DAGs run. It is the largest cost of the PoC.
- Redshift Serverless bills only while queries run. The NAT gateway bills hourly.
- QuickSight uses the account's existing subscription (users are billed by QuickSight). The dashboard uses direct query, so each view of it runs a few short queries on Redshift Serverless.
- `scripts/cdk.sh destroy` deletes the stack. With the default `obs:removalPolicy` of `retain`, the S3 buckets and the Redshift namespace and workgroup are kept, so no data is lost. Deploy with `-c obs:removalPolicy=destroy` if you want `cdk destroy` to delete them too.
- Retained resources keep their names, so delete them (or change the names in `infra/cdk.json`) before deploying the stack again.

## Notes

- dbt: the PoC uses dbt Core v1 (`dbt-core`, Apache 2.0). dbt v2, published on PyPI as `dbt`, has a proprietary license.
- The Redshift admin password is generated by Redshift and stored in Secrets Manager. Pipelines don't use it; they authenticate with IAM.
- Run logging is fail-open: if Redshift can't be reached, the callbacks write a warning to the task log and the task carries on.
