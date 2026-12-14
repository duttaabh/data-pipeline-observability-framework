# Runbook

How to deploy, run, demo, extend and remove the PoC. The design is in [poc-plan.md](poc-plan.md), the results of the tests in [test-evidence.md](test-evidence.md). Commands run from the repo root, in a virtualenv with the SDK installed (`pip install -e sdk`), unless noted.

## 1. What runs where

| Piece | Where | Name (defaults) |
|---|---|---|
| Orchestration | MWAA, Airflow 3.3.1 | Environment `obs-poc`; web UI URL in the stack output `MwaaWebserverUrl` |
| DAGs and dbt projects | MWAA bucket `dags/` | `orders_source_generator`, `orders_pipeline`, `customer_source_generator`, `customer_dimension`, `customer_orders`, `obs_run_logging_demo`, `obs_smoke_test` |
| SDK | `plugins.zip` + `requirements.txt` in the MWAA bucket | `obs_sdk` wheel, built by `cdk synth` |
| Warehouse | Redshift Serverless | Workgroup and namespace `obs-poc`, database `analytics` |
| Observability data | Redshift schemas `obs` and `dq` | Tables and views in [er-diagram.md](er-diagram.md) |
| Rules and inventory | Git (`config/`), loaded into `obs.dq_rules` and `obs.job_inventory` | `scripts/warehouse.py load-rules`, `load-inventory` |
| dbt logs, AI transcripts | S3 artifacts bucket | `dbt/...`, `ai-transcripts/...` |
| AI checks | Amazon Bedrock, on-demand Converse | `us.anthropic.claude-sonnet-5-5` (`obs:bedrockModelId`) |
| Dashboard | QuickSight, in the deployment region | Dashboard "Data Pipeline Observability" (`obs-poc-observability`) |

The AWS profile, region and stack name come from `deploy.env` (copy `deploy.env.example`). Its values win over `AWS_PROFILE` and `AWS_REGION` in your shell; the scripts print a note when they differ.

## 2. First deployment

Details and prerequisites are in the [README](../README.md#deploy-and-set-up). The phase scripts run each phase's steps in order:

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

The same steps one at a time, in order:

| # | Step | Command | Takes |
|---|---|---|---|
| 1 | Bootstrap CDK (once per account and region) | `scripts/cdk.sh bootstrap` | 2 min |
| 2 | Invoke the Bedrock model once as an admin, to start its Marketplace subscription | Bedrock console playground | 1 min |
| 3 | Deploy the stack | `scripts/cdk.sh deploy` | 30 to 45 min (MWAA) |
| 4 | Smoke test. Its first Redshift query creates the database user of the MWAA role | `python scripts/airflow_runs.py trigger obs_smoke_test --wait` | 1 min |
| 5 | Schema, roles, grants, views and the QuickSight database user | `python scripts/warehouse.py setup` | 1 min |
| 6 | Job inventory and rules | `python scripts/warehouse.py load-inventory` and `load-rules` | 1 min |
| 7 | Dashboard | `python scripts/dashboard.py apply` | 2 min |
| 8 | Seven days of history (baseline for the AI checks) | `python scripts/airflow_runs.py backfill-orders` | about 50 min |
| 9 | Customer dimension and customer orders for the same dates | `python scripts/airflow_runs.py backfill-customers --start-date <first order date> --end-date <last>` | about 4 min per date |

Step 4 logs a warning on the very first run because the `obs` tables don't exist yet; run logging is fail-open, so the tasks still pass. Step 5 is safe to repeat and must run again after any deploy that changes `sql/`.

## 3. Daily operations

**Load a day.** The generator writes the day's extract (10 million rows by default), then the pipeline loads it:

```bash
python scripts/airflow_runs.py trigger orders_source_generator --conf '{"order_date": "2026-12-20"}' --wait
python scripts/airflow_runs.py trigger orders_pipeline --conf '{"order_date": "2026-12-20"}' --wait
```

Add `"rows": 100000` to the generator's conf for a quick run. `orders_pipeline` allows one run at a time.

**Customer pipelines.** For each business date, in date order: the CRM generator writes the day's changes, `customer_dimension` applies them, and `customer_orders` builds the fact once both `orders_pipeline` and `customer_dimension` have published the date:

```bash
python scripts/airflow_runs.py trigger customer_source_generator --conf '{"business_date": "2026-12-20"}' --wait
python scripts/airflow_runs.py trigger customer_dimension --conf '{"business_date": "2026-12-20"}' --wait
python scripts/airflow_runs.py trigger customer_orders --conf '{"order_date": "2026-12-20"}' --wait
```

The dimension applies dates in order. The latest applied date can be re-run (its versions are rolled back first); an earlier one can't, and `build_dimension` fails saying so. `customer_orders` can be re-run for any date. If an upstream isn't ready, its `check_upstream` step fails without retries and names the upstream run; fix and re-run that first.

**Re-run a day.** Trigger `orders_pipeline` again with the same `order_date`. The MERGE updates the day's rows in silver (counted as updated), dbt replaces the date in gold_audit, and `publish` replaces it in gold. Earlier results stay in `obs.dq_stats`; the dashboard and views use the latest per run.

**Check a run.**
- Dashboard: sheet 1 (Pipelines) shows what needs attention (failed, warned or missing runs, with the steps to look at) and then every pipeline, for the latest run or the date picked in Run date. Click a row to see the run and its step attempts (sheet 2), with the steps that need attention first; pick a step, or click one, to see only its data quality (sheet 3). Every sheet has Run date and Pipeline pickers, sheets 2 and 3 a Step picker; opened directly, they show the latest run of every pipeline.
- Airflow UI: the "Airflow run" link on the dashboard opens the run.
- SQL (Query Editor v2 or the Data API):

  ```sql
  select run_date, status, dq_status, rules_failed, rules_warned, bad_records, triage_summary, airflow_run_url
  from obs.dash_runs where pipeline_id = 'orders_pipeline' order by start_ts desc limit 10;
  ```

**Find a log.** Every step attempt and rule result links to its Airflow UI log and its CloudWatch log stream (`airflow-obs-poc-Task`). dbt steps also link to `dbt.log` and the dbt artifacts in S3; AI rules link to their transcript in S3.

**Investigate a failure.**
1. Read the run's AI triage on the dashboard (or `obs.dash_triage`): category, likely cause, suggested actions.
2. Look at the rule results of the run (`obs.dash_dq_results`, `is_latest = 1`); the message, observed and expected values say what failed.
3. For quarantined rows, query `obs.dash_bad_records` (or `dq.bad_records`) for the run: each row has the original record and the rules it failed.
4. Open the task's log from the link. A data quality failure is an `AirflowFailException` with the rule and message; Airflow doesn't retry it, because retrying wouldn't change the data.
5. Fix the source or the logic, then re-run the day.

## 4. Data quality operations

**Change a rule.** Edit `config/dq_rules/<pipeline>.yml`, then:

```bash
python scripts/warehouse.py validate-inventory   # offline: rules are checked against the job inventory
python scripts/warehouse.py load-rules           # replaces the pipeline's rules in obs.dq_rules
```

No DAG change or deploy is needed; the next run uses the new rules. Each result records the version (a hash) of the rule it was evaluated with. The rule types and their parameters are in [data-quality-rules.md](data-quality-rules.md).

**Make an AI rule blocking.** Add `severity: error` to the rule and load the rules. A FAIL verdict then fails `ai_validate` and `publish` doesn't run. Keep AI rules at `warn` until their verdicts have been reliable for a while.

**Change an AI prompt.** Prompts are in `sdk/src/obs_sdk/ai/prompts.py`. Change the prompt's version string together with its text, so results and cached logic checks are tied to the right prompt. This is an SDK change, so it needs `scripts/cdk.sh deploy`.

**Quarantined rows.** `dq.bad_records` keeps every quarantined row with status `new`. Reprocessing isn't automated in the PoC; after fixing the source, re-run the day. To mark rows as handled (as the Redshift admin; the pipeline role can only insert):

```sql
update dq.bad_records set status = 'ignored' where pipeline_run_id = '<pipeline_run_id>';
```

## 5. Demo script

The quickest way to run the scenarios is the phase scripts: `scripts/phases/phase4-data-quality.sh` (1, 2, 3, 4, 6), `phase5-ai-checks.sh` (5, 7, 8, 9, 10, 11), `phase2-run-logging.sh` (12) and `phase8-customers.sh` (14, 15). Pass scenario numbers to run only some, for example `scripts/phases/phase5-ai-checks.sh 8 9`. The commands they run are below.

Each scenario is in [poc-plan.md](poc-plan.md#6-demo-scenarios-acceptance-tests); the results from the PoC account are in [test-evidence.md](test-evidence.md). Use new dates after the backfill so the AI checks have history. Generate, then load:

```bash
gen()  { python scripts/airflow_runs.py trigger orders_source_generator --wait --conf "$1"; }
load() { python scripts/airflow_runs.py trigger orders_pipeline --wait --conf "$1"; }
```

| # | Scenario | Commands | What to show |
|---|---|---|---|
| 1 | Clean data | `gen '{"order_date": "D1"}'`, `load '{"order_date": "D1"}'` | All rules PASS, no triage |
| 2 | Some bad rows | `gen '{"order_date": "D2", "defects": {"null_customer": 0.005, "unknown_customer": 0.005, "negative_amount": 0.005, "duplicate": 0.002}}'`, then `load` | About 1.7% quarantined, staged = loaded + quarantined, published |
| 3 | Too many bad rows | `gen '{"order_date": "D3", "defects": {"unknown_status": 0.04, "bad_currency": 0.03}}'`, then `load` | `cleanse_conform` FAIL on `orders_bad_record_ratio`, nothing loaded, `ai_triage` explains it |
| 4 | Renamed column | `gen '{"order_date": "D4", "rows": 1000000, "defects": {"renamed_columns": {"amount": "order_amount"}}}'`, then `load` | `orders_schema` FAIL before COPY |
| 5 | Volume drop | `gen '{"order_date": "D5", "rows": 3000000}'`, then `load` | `daily_sales_variance` WARN, about 70% down |
| 6 | dbt includes cancelled orders | `load '{"order_date": "D1", "demo_logic_bug": "include_cancelled"}'` | `daily_sales_reconciles` FAIL, `publish` doesn't run |
| 7 | Logic bug the totals don't show | `load '{"order_date": "D1", "demo_logic_bug": "avg_per_customer"}'` | Deterministic rules pass; `daily_sales_logic` WARN (verdict FAIL) |
| 8 | Amounts in pence for one country | `gen '{"order_date": "D6", "defects": {"cents_country": "GB"}}'`, then `load` | `orders_distribution_drift` and `daily_sales_variance` flag GB at about 100 times |
| 9 | Bad rows from one country | `gen '{"order_date": "D7", "defects": {"null_customer": 0.03, "defect_country": "BR"}}'`, then `load` | `orders_integrity` WARN naming BR |
| 10 | AI rule blocks publish | Set `severity: error` on `daily_sales_logic`, `load-rules`, repeat 7 | `ai_validate` FAIL (cached verdict), `publish` doesn't run |
| 11 | Bedrock fails | `load '{"order_date": "D1", "demo_ai_error": true}'` | AI checks ERROR, run succeeds |
| 12 | Task error and retry | Trigger `obs_run_logging_demo`, then again with `{"fail_publish": true}` | Retry and failure attempts with errors and log links |
| 13 | Missing pipeline | Nothing to run: `returns_pipeline` is in the inventory with no DAG | Dashboard: NEVER_RUN |
| 14 | Conflicting customer rows from the CRM | `trigger customer_source_generator` with `{"business_date": "D8", "defects": {"duplicate": 0.1}}`, then `customer_dimension` and `customer_orders` for D8 | `customer_changes_one_per_customer` quarantines the extra rows, `customer_changes_bad_record_ratio` FAIL, nothing applied; `customer_orders` fails `check_upstream` naming the dimension run |
| 15 | Wrong version join in the fact | `trigger customer_orders` with `{"order_date": "D1", "demo_logic_bug": "strict_validity"}` | `fct_customer_orders_has_customer_version` FAIL (orders of customers who changed that day), amounts still reconcile, `publish` doesn't run |

After the demo:
- Set `daily_sales_logic` back to `warn` and run `load-rules`.
- Re-run D1 normally (`load '{"order_date": "D1"}'`) so gold_audit and gold hold the correct build.
- Days 5, 8 and 9 stay in silver and gold with their problems, as examples. Re-generate them without defects and load them again to replace them.

## 6. Adding a new pipeline

The framework needs four things from a pipeline: callbacks on its DAG, business names in the job inventory, optional rules, and the rule engine in the steps that check data. The dashboard picks the pipeline up on its next run.

**1. Instrument the DAG** (`dags/my_pipeline.py`):

```python
from obs_sdk.integrations.airflow import dag_callbacks, log_metrics, task_callbacks

@dag(dag_id="my_pipeline", default_args={**task_callbacks(), "retries": 1}, params={"run_date": Param(...)},
     **dag_callbacks())
def my_pipeline():
    @task
    def load():
        ...
        log_metrics(records_read=1000, records_inserted=980, records_rejected=20)
```

Every attempt is then logged with its status, timings, error and log links. Name the business-date parameter `run_date` (or `business_date`, `order_date`) so the dashboard shows runs by the day of data they processed. Shared code goes in a package next to the DAG (like `dags/orders_lib/` or `dags/customer_lib/`, listed in `dags/.airflowignore`), not in a top-level module. `customer_dimension` and `customer_orders` are worked examples of a second and third pipeline built this way.

**2. Add business names** in `config/inventory/my_pipeline.yml` (copy `orders_pipeline.yml`): the pipeline's business name, description, owner, domain, schedule, SLA and criticality, and one entry per task (`group.task` inside task groups) with a business name, type (`python`, `sql`, `bash`, `dbt`, `dbt_model`, `ai`, `sensor`, `other`) and target table. Add a `business_definition` to steps whose logic the AI logic check should review. The DAG tests fail if a task is missing from the inventory.

**3. Add rules** (optional) in `config/dq_rules/my_pipeline.yml`, with `step` set to the task that runs each rule. See [data-quality-rules.md](data-quality-rules.md) for every type.

**4. Run the rules in the steps**, with the engine from `obs_sdk.data_quality`:

```python
from obs_sdk.data_quality import DataQualityError, RuleEngine, raise_if_blocking
from obs_sdk.integrations.airflow import fail_task, step_ref, task_log_links

@task
def validate():
    context = get_current_context()
    dq = RuleEngine(store, step_ref(context), run_values={"run_date": context["params"]["run_date"]})
    results = dq.check_step()                     # every batch rule of this step
    dq.record(results, task_log_links(context))   # obs.dq_stats and obs.dq_logs
    try:
        raise_if_blocking(results)
    except DataQualityError as error:
        fail_task(error)                          # fails without retries
```

To depend on another pipeline, check its latest run for the date the way `check_upstream` in `dags/customer_lib/facts.py` does (`obs.pipeline_run_stats` joined to `obs.run_info`). For row rules with quarantine, follow `cleanse_conform` in `dags/orders_lib/pipeline.py`: `tag_rows()` on the staging table, `check_bad_ratio()`, then the MERGE of clean rows and `quarantine_statement()` in one transaction, then `check_counts()`. For AI rules, add an `ai_validate` task that calls `pipeline.ai_validate()` (or `obs_sdk.ai.AIValidator` directly), and a teardown task that calls `obs_sdk.ai.triage_run()`; see `dags/orders_pipeline.py`.

**5. Test and ship:**

```bash
pytest -q tests                                   # DAG integrity, inventory, your tests
python scripts/warehouse.py validate-inventory
scripts/sync_dags.sh                              # DAGs only, no MWAA update
python scripts/warehouse.py load-inventory
python scripts/warehouse.py load-rules
```

A pipeline that only uses the SDK as it is needs no deploy. Tables the pipeline creates go in schemas the `obs_pipeline` role can create in (`staging`, `silver`, `gold_audit`, `gold`); other schemas need grants in `sql/grants/`.

## 7. Changing the platform

| Change | What to run | Effect |
|---|---|---|
| DAGs or the dbt project | `scripts/sync_dags.sh` | Picked up in a minute or two, no MWAA update |
| `sdk/` (including prompts) | `scripts/cdk.sh deploy` | New wheel, MWAA update of 20 to 25 minutes |
| `mwaa/startup.sh` or `obs:*` settings in `infra/cdk.json` | `scripts/cdk.sh deploy` | MWAA update of 20 to 30 minutes |
| `sql/` (tables, views, grants) | `python scripts/warehouse.py setup` | New tables in `sql/ddl/`, changes to existing tables in `sql/migrations/` (applied once, tracked in `obs.schema_migrations`) |
| Dashboard layout or datasets | `python scripts/dashboard.py apply` | Publishes a new dashboard version |
| Redshift capacity | `obs:redshiftBaseCapacity` or `obs:redshiftMaxCapacity`, then deploy | One capacity change per deploy |

Always deploy with `scripts/cdk.sh`; the CDK app refuses to run if the profile or region doesn't match `deploy.env`. Run `scripts/cdk.sh diff` first.

## 8. Troubleshooting

| Symptom | Cause | Fix |
|---|---|---|
| `ExpiredToken` from any script | The AWS session expired | Sign in to the profile again |
| A DAG shows an import error during a deploy | MWAA installs the new SDK while the new DAG files are already synced | Wait for the MWAA update to finish |
| `warehouse.py setup` says the database user doesn't exist | The MWAA role hasn't connected to Redshift yet | Run `obs_smoke_test`, then setup again |
| Task logs show "obs_sdk: could not ..." warnings | Run logging couldn't write (for example before `setup`) | Fail-open by design; check Redshift and the grants |
| A step fails with `AirflowFailException: ... data quality rule(s) blocked the step` | A blocking rule failed | Read the rule result and the triage; fix the data, then re-run the day |
| An AI rule records ERROR | Bedrock call failed, or its inputs couldn't be computed | Open its transcript (dashboard link) for the error. Check model access in Bedrock, `obs:bedrockModelId`, and that the dbt step passed its compiled SQL |
| AI variance or drift says "Not evaluated" | Fewer than 2 earlier days of data | Backfill or load more days |
| `load-rules` reports rule errors | The file doesn't match the inventory or the rule's parameters | The message lists every problem with the rule ID |
| A regex rule behaves differently than in Python | Redshift needs patterns as literals; backslashes are escaped for Redshift | Write the pattern as in Python; see the regex rule in [data-quality-rules.md](data-quality-rules.md#regex) |
| Dashboard visuals or pickers show "Your database generated a SQL exception" | A missing grant for the QuickSight user, a view that fails, or the user's `search_path` not set (QuickSight's row-count probe then reads the real `svv_table_info`, which the user may not read) | Find the failed query in `sys_query_history` for user `quicksight_reader`, or query the view as that user (secret in the stack output `QuickSightReaderSecretArn`) with the Data API; run `warehouse.py setup`, which sets the grants and the search path |
| `dashboard.py apply` fails with ConflictException | QuickSight was still updating the resource | Run `apply` again |
| The QuickSight data source shows `CREATION_FAILED` | The VPC connection, security groups or credentials | Check the VPC connection is AVAILABLE in QuickSight, then run `warehouse.py setup` (it resets the user's password from the secret) and `apply` |
| A dbt model's rows show as -1 or blank | dbt-redshift doesn't report rows on the run that creates a table | The pipeline counts the rows itself in that case |

## 9. Cost and removal

**Cost.** MWAA bills every hour it exists and is the largest cost. The NAT gateway bills hourly. Redshift Serverless bills for the seconds queries run (a 10-million-row day keeps it busy for a few minutes; each dashboard view runs a few short queries). Bedrock bills per token (about five calls per run, a few thousand tokens each). QuickSight bills per user under the account's subscription.

**Removal.** Nothing in the PoC removes itself. To remove it:

1. Delete the QuickSight objects `dashboard.py` created (they aren't in the stack, and the data source uses the stack's VPC connection):

   ```bash
   eval "$(python3 scripts/deploy_env.py --shell)"   # the profile and region from deploy.env
   ACCOUNT=$(aws sts get-caller-identity --query Account --output text)
   aws quicksight delete-dashboard --aws-account-id "$ACCOUNT" --dashboard-id obs-poc-observability
   for view in dash-pipeline-days dash-pipeline-choices dash-runs dash-step-attempts dash-dq-results dash-triage dash-bad-records; do
     aws quicksight delete-data-set --aws-account-id "$ACCOUNT" --data-set-id "obs-poc-$view"
   done
   aws quicksight delete-data-source --aws-account-id "$ACCOUNT" --data-source-id obs-poc-redshift
   ```

2. Delete the stack: `scripts/cdk.sh destroy`. With the default `obs:removalPolicy` of `retain`, the S3 buckets, the Redshift namespace and workgroup and the QuickSight reader secret are kept, so no data is lost. Deploy with `-c obs:removalPolicy=destroy` beforehand if they should go too.
3. Retained resources keep their names; delete them, or change the names in `infra/cdk.json`, before deploying the stack again.

## 10. Security notes

- Pipelines authenticate to Redshift with IAM (the MWAA role's database user, role `obs_pipeline`). Only `warehouse.py` uses the admin secret.
- The QuickSight user can read only the `obs.dash_*` views. Its password is generated in Secrets Manager and never written to SQL text, templates or files.
- The AI checks send only aggregates and metadata to Bedrock, never rows. Values from source data that aren't simple words are sent as labels in a separate data section.
- The MWAA role is limited to the PoC buckets, the Redshift workgroup and the configured Bedrock model. QuickSight reaches Redshift only through its VPC connection, on port 5439.
- When sharing logs or screenshots, mask the AWS account ID (it appears in ARNs and log group names) and the S3 bucket owner ID.
