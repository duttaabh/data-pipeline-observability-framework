# Test evidence

This document records the tests run for the PoC and their results: the automated suites run locally, and the acceptance scenarios run end to end on AWS. Screenshots come from the deployed environment. AWS account IDs are replaced with `<account-id>`, and the bucket owner ID is blacked out.

## Summary

| Area | Result |
|---|---|
| Automated tests (local, no AWS) | 238 tests pass: SDK 94, DAGs and scripts 115, infrastructure 29 |
| Acceptance scenarios 1 to 15 (on AWS) | All 15 behave as specified in [poc-plan.md](poc-plan.md#6-demo-scenarios-acceptance-tests), including the two for the customer pipelines |
| Several pipelines (on AWS) | Customer Dimension and Customer Orders loaded 15 business dates; the dashboard shows all 8 pipelines with no change to it, and a failure in one pipeline shows as the cause in the pipeline that depends on it |
| Dashboard drill-down (on AWS) | What needs attention → run and steps → a step's data quality, the stats rows, the date, pipeline and step pickers and direct entry work, with no SQL errors |
| Gold reconciles with silver | Exact match of order count and revenue in `gold.daily_sales`, and of order count and amount in `gold.fct_customer_orders`, for every published date (13 dates) |
| Log links | Airflow UI, CloudWatch and S3 transcript links open the right attempt or object |
| Least privilege of the dashboard user | Reads the `obs.dash_*` views; denied on the obs tables, `dq.bad_records`, `silver` and the real `svv_table_info` |

**Environment.** AWS region us-east-2, stack `ObsPocStack`. MWAA `obs-poc` (Airflow 3.3.1, `mw1.small`). Redshift Serverless `obs-poc` at 8 RPUs. Bedrock `us.anthropic.claude-sonnet-5-5`. QuickSight Enterprise. Local tests used Python 3.12.16, Airflow 3.3.1, DuckDB 2.0.1 and sqlglot 30.15.0. The orders runs took place on 2026-12-13 and the customer pipeline runs on 2026-12-14 (UTC). The Airflow UI shows times in UTC-5, and the dashboard and Redshift show UTC.

**Data volume.** 10 million orders per day (3 million on the scenario 5 day). Silver holds 122.8 million rows over 13 dates. Over the test runs, the obs schema collected 1,501 run events, 252 rule results with 712 log links, 1,580,161 quarantined rows and 9 triage summaries. The customer dimension holds 1,128,905 versions of 1,029,818 customers (15 business dates of about 12,000 changes each), and `gold.fct_customer_orders` 122.8 million orders over the same 13 dates as silver.

## 1. Automated tests

All three suites run without AWS access. The SDK and DAG suites run the repo's real Redshift DDL, views and pipeline SQL on DuckDB, translated with sqlglot. They also run the real dbt model SQL and the data quality rules from `config/dq_rules/`.

```bash
cd sdk && pytest -q                       # 94 passed
pytest -q tests                           # 115 passed (repo root, Airflow 3.3.1 venv)
cd infra && pytest -q tests               # 29 passed
```

| Suite | File | Tests | What it covers |
|---|---|---|---|
| SDK | `test_ai_validation.py` | 22 | AI profiles (integrity, variance, drift, logic), stubbed Bedrock answers (valid, invalid JSON, wrong schema, cut off, exceptions), evidence filtering, FAIL-to-WARN downgrade, error-severity blocking, logic cache, triage, schema limits of structured outputs |
| | `test_airflow_integration.py` | 14 | Callbacks for start, success, retry, failure and skip; record counts; log links; run parameters and business date |
| | `test_dashboard_views.py` | 7 | Dashboard views: business date, data quality status, latest attempt, triage, transcript links, never-run and unregistered pipelines, drill-down keys (latest run overall and per date), what needs attention per step, AI counts, step picker values |
| | `test_data_quality.py` | 17 | Rule file validation, type patterns, header checks, row tagging and quarantine, bad-record ratio, row accounting, reconciliation, batch rules, recording, regex literals |
| | `test_dbt_integration.py` | 5 | dbt run results, per-model events, artifact upload, failed runs, compiled SQL and model docs |
| | `test_inventory.py` | 7 | Job inventory loading and validation |
| | `test_links.py` | 4 | Airflow UI, CloudWatch and S3 console URLs |
| | `test_redshift_data_store.py` | 11 | Data API store with a stubbed client: parameters, batches, paging, timeouts, errors |
| | `test_settings.py` | 7 | Settings from `AIRFLOW__OBS__*` variables |
| DAGs and scripts | `test_dag_integrity.py` | 20 | All 7 DAGs import, every task is in the job inventory, callbacks are attached, task order of every pipeline, the triage teardown tasks |
| | `test_customer_pipelines.py` | 12 | The CRM generator (snapshot matches the orders customers, deterministic changes that carry earlier ones, defects); the dimension from the snapshot, new versions, idempotent re-run, date order, duplicate rows blocked; the upstream check; the fact's version links, validation and publish, and the strict-validity bug |
| | `test_orders_pipeline.py` | 13 | `cleanse_conform` on generated files: clean day, rerun, bad rows quarantined, ratio limit, renamed column; validate, the cancelled-orders bug and the per-customer bug; publish; `ai_validate` inputs |
| | `test_orders_generator.py` | 14 | Deterministic generator, defects (including one-country defects), cents, renamed columns |
| | `test_warehouse_script.py` | 9 | Setup, migrations, roles, the hashed QuickSight user password, inventory and rules loading |
| | `test_dashboard_script.py` | 13 | The QuickSight dashboard definition, checked offline against the views' real columns: drill-down actions (pipeline, run, step), default selection, filters per sheet, the step picker, stats rows, sort orders, pagination, versioned visual IDs |
| | `test_phase_scripts.py` | 21 | The phase scripts parse, have usage text, and their dry runs print the right commands: options passed through, scenario days from `SCENARIO_START`, scenario 10 restoring the rules file |
| | `test_deploy_env.py`, `test_run_logging_demo.py`, `test_smoke_test_tasks.py` | 13 | `deploy.env` handling, the demo DAG with Airflow's `dag.test()`, smoke test tasks |
| Infrastructure | `test_stack.py` | 25 | CloudFormation template: VPC, MWAA, Redshift, IAM scoping, buckets, Bedrock permission, QuickSight VPC connection and secret, configuration validation |
| | `test_python_packages.py` | 4 | Reproducible SDK wheel and `plugins.zip` |

## 2. Acceptance scenarios on AWS

Scenarios 1 to 11 generate a day of data with `orders_source_generator`, then run `orders_pipeline`; 14 and 15 use the customer pipelines. The commands are in [runbook.md](runbook.md#5-demo-script). Rule results are the latest evaluation per run, from `obs.dash_dq_results`.

### Overview in Airflow

The `orders_pipeline` DAG with its tasks, including `ai_validate` and the `ai_triage` teardown task (marked with an arrow), and the recent failed runs from the scenarios:

![orders_pipeline in the Airflow UI](images/evidence/airflow-orders-overview.png)

### Scenario 1: clean data

| | |
|---|---|
| Setup | 2026-12-12 (Phase 4) and 2026-12-16 (Phase 5): 10 million rows, no defects |
| Expected | All checks pass, gold published |
| Observed | 2026-12-12: all 15 deterministic rules PASS, 10,000,000 rows inserted, published, 1.4 minutes. 2026-12-16: all 19 rules PASS, including the 4 AI checks; no triage because nothing failed or warned; 2.5 minutes |
| Result | Pass |

Step timings for 2026-12-16 from `obs.dash_step_attempts`:

| Step | Seconds | Read | Inserted |
|---|---|---|---|
| `read_from_source` | 5.0 | 10,000,000 | 10,000,000 |
| `cleanse_conform` | 42.5 | 10,000,000 | 10,000,000 |
| `aggregate.dbt_build` | 15.2 | | 10 |
| `aggregate.validate` | 11.2 | | |
| `ai_validate` | 51.8 | | |
| `publish` | 7.9 | | 10 |
| `ai_triage` | 11.6 | | |

### Scenario 2: some bad rows

| | |
|---|---|
| Setup | 2026-12-13: 0.5% null customers, 0.5% unknown customers, 0.5% negative amounts, 0.2% duplicates |
| Expected | Bad rows go to `dq.bad_records`, the rest load, counts reconcile, the pipeline completes |
| Observed | 10,019,729 rows staged. 169,379 (1.69%) quarantined and 9,850,350 loaded, which adds up exactly. Four row rules WARN: `orders_amount_range` 50,351, `orders_required_fields` 50,111, `orders_known_customer` 49,996, `orders_unique_id` 19,729. `orders_bad_record_ratio` PASS at 1.690%, `orders_no_rows_lost` PASS. Published |
| Result | Pass |

### Scenario 3: bad rows above the threshold, with triage

| | |
|---|---|
| Setup | 2026-12-14: 4% unknown statuses, 3% malformed currency codes. Run in Phase 4, and run again in Phase 5 to show triage |
| Expected | `cleanse_conform` fails, silver untouched, later steps don't run, the triage summary explains the cause |
| Observed | `orders_bad_record_ratio` FAIL: 687,634 of 10,000,000 rows (6.876%), with a limit of 5%. The task failed on its first attempt without a retry. 0 rows inserted; silver and gold have no rows for the date. The 687,634 bad rows are in `dq.bad_records`. Triage, category `source_data`: "About 6.9% of incoming orders rows failed validation, mainly invalid status values (399,612) and malformed currency codes (299,986)... spread across all countries and channels, which points to an upstream source issue rather than a pipeline bug." |
| Result | Pass |

The run in Airflow: `cleanse_conform` failed, the steps after it are `upstream_failed`, and `ai_triage` still ran:

![Scenario 3 run](images/evidence/airflow-s3-run.png)

The task log shows why the step failed:

![Scenario 3 cleanse_conform log](images/evidence/airflow-s3-cleanse-log.png)

### Scenario 4: a source column is renamed

| | |
|---|---|
| Setup | 2026-12-15: 1 million rows, `amount` renamed to `order_amount` in the file headers |
| Expected | `schema_validation` fails before anything loads |
| Observed | `orders_schema` FAIL: "2 of 2 files don't match the contract (missing ['amount'], unexpected ['order_amount'])". `cleanse_conform` read 0 rows and failed after 6.7 seconds, having read only the files' headers. It was the only rule evaluated, and nothing was copied to staging |
| Result | Pass |

### Scenario 5: volume drop

| | |
|---|---|
| Setup | 2026-12-17: 3 million rows instead of 10 million |
| Expected | Deterministic rules pass, `ai_variance` warns |
| Observed | All 15 deterministic rules PASS. `daily_sales_variance` verdict FAIL, status WARN (severity `warn`): "order_count is down about 70% against the recent median, and every country shows the same drop in orders and revenue. This looks like incomplete data, not a real change in business." Published. Triage, `source_data`: "The source extract appears incomplete" |
| Result | Pass |

### Scenario 6: dbt model includes cancelled orders

| | |
|---|---|
| Setup | 2026-12-12 run again with `demo_logic_bug: include_cancelled` |
| Expected | `aggregate_reconciliation` fails, gold isn't published |
| Observed | `daily_sales_reconciles` FAIL: "10 of 10 groups don't match silver.orders" (gold_audit revenue 15.90 billion against 14.79 billion in silver). `aggregate.validate` failed and `publish` didn't run. `gold.daily_sales` kept its earlier rows. The date was then run again normally, and gold and gold_audit match |
| Result | Pass |

![Scenario 6 validate log](images/evidence/airflow-s6-validate-log.png)

### Scenario 7: a logic bug the totals don't show

| | |
|---|---|
| Setup | 2026-12-16 run again with `demo_logic_bug: avg_per_customer`, so `avg_order_value` is divided by distinct customers instead of orders |
| Expected | Totals still match, `ai_logic_adherence` flags it |
| Observed | All deterministic rules PASS, including the reconciliation. `daily_sales_logic` verdict FAIL, status WARN: "avg_order_value is computed as revenue divided by distinct customers rather than by order_count, so it contradicts the business definition". Evidence keys: `transformation_sql`, `business_definition`, `model_docs.columns.avg_order_value`. Triage, `transformation_logic`. Published, because the rule only advises. A later normal run of the date restored gold |
| Result | Pass |

The plan first described this scenario as a model that groups by UTC date. That bug changes the per-date totals, so the deterministic reconciliation fails it first and the AI step never runs. See [poc-plan.md](poc-plan.md) for the reasoning.

### Scenario 8: one country's amounts arrive in pence

| | |
|---|---|
| Setup | 2026-12-18: GB amounts multiplied by 100 |
| Expected | Values stay inside the allowed range, `ai_distribution_drift` flags the unit change |
| Observed | `orders_amount_range` PASS: every value is within 0 to 1,000,000. `orders_distribution_drift` verdict FAIL, status WARN: "GB amounts are about 100 times the baseline across p50, p90, p99 and mean". `daily_sales_variance` verdict FAIL as well: "GB revenue... about 100 times its usual level, while GB order count is normal". Triage, `source_data`: "most likely in pence instead of pounds" |
| Result | Pass |

An excerpt from the drift check's transcript (`s3://<artifacts bucket>/ai-transcripts/orders_pipeline/manual__2026-12-13T14_57_50.770740+00_00/ai_validate/attempt=1/orders_distribution_drift.json`). The model received 247 facts, all aggregates, and no rows:

```json
{
  "prompt_version": "drift-v2",
  "model_id": "us.anthropic.claude-sonnet-5-5",
  "facts (excerpt)": {
    "baseline.runs": 7,
    "amount.by_country.GB.p50.today": 3574.32,
    "amount.by_country.GB.p50.baseline": 35.75,
    "amount.by_country.GB.p50.ratio": 99.981,
    "amount.by_country.GB.mean.ratio": 99.979,
    "amount.by_country.US.p50.ratio": 1.001
  },
  "usage": {"inputTokens": 6865, "outputTokens": 621},
  "latency_seconds": 5.94,
  "answer": {
    "verdict": "FAIL",
    "confidence": 0.95,
    "findings": [{
      "issue": "GB order amounts are ~100x the baseline in every statistic, which looks like a unit change (e.g. pounds vs pence).",
      "evidence": ["amount.by_country.GB.p50.ratio", "amount.by_country.GB.p90.ratio", "amount.by_country.GB.p99.ratio", "amount.by_country.GB.mean.ratio"],
      "suggested_action": "Check the GB source feed and the transformation for a currency minor-unit or multiplier change, fix it and reprocess today's GB orders before publishing."
    }]
  }
}
```

The transcript in S3, opened from the dashboard's "AI transcript" link (owner ID blacked out):

![AI transcript in S3](images/evidence/console-s3-ai-transcript.png)

### Scenario 9: all quarantined rows come from one country

| | |
|---|---|
| Setup | 2026-12-19: 3% null customers, only in BR rows |
| Expected | `ai_integrity_review` points to that country's feed |
| Observed | `orders_required_fields` WARN with 17,757 rows quarantined, and 9,982,243 loaded. `orders_integrity` verdict WARN: "all 17,757 quarantined rows come from country BR (2.964% quarantine rate) while every other country has 0%". Triage, `source_data`: "points to a problem in the BR source feed" |
| Result | Pass |

### Scenario 10: an AI rule set to `error` returns FAIL

| | |
|---|---|
| Setup | Scenario 7 run again, with `daily_sales_logic` loaded at severity `error` |
| Expected | `publish` doesn't run |
| Observed | `daily_sales_logic` status FAIL, `cached = Yes`: the logic answer from scenario 7 was reused because the SQL was unchanged, so no Bedrock call was made for it. `ai_validate` failed and `publish` didn't run, so gold kept the correct rows. Triage: "The AI logic-adherence check caught this and blocked the run". The rules were then loaded at severity `warn` again |
| Result | Pass |

![Scenario 10 ai_validate log](images/evidence/airflow-s10-ai-validate-log.png)

The same attempt's log in CloudWatch, opened from the dashboard's "CloudWatch" link:

![CloudWatch log of ai_validate](images/evidence/console-cloudwatch-ai-validate-log.png)

### Scenario 11: Bedrock call fails (forced)

| | |
|---|---|
| Setup | 2026-12-16 run again with `demo_ai_error: true`, so the AI checks call a model ID that doesn't exist |
| Expected | The AI checks record ERROR, the pipeline continues |
| Observed | All four AI checks ERROR: "Bedrock call failed: ValidationException ... The provided model identifier is invalid". `ai_validate` succeeded, `publish` ran, and the run status is SUCCESS. Triage, category `configuration`: "The data itself loaded and published normally..., but it was not reviewed by the AI checks" |
| Result | Pass |

### Scenario 12: task error and retry

| | |
|---|---|
| Setup | `obs_run_logging_demo`, run once as is and once with `fail_publish: true` (Phase 2) |
| Expected | Each attempt is logged with its error and log links |
| Observed | `transform_orders` attempt 1 UP_FOR_RETRY ("RuntimeError: Simulated transient error: source API timed out"), then attempt 2 SUCCESS. In the second run, `publish_orders` FAILED ("ValueError: Simulated failure: target table gold.daily_sales is locked"). Every attempt has an Airflow UI and a CloudWatch link |
| Result | Pass |

### Scenario 13: a pipeline in the inventory never runs

| | |
|---|---|
| Setup | `config/inventory/returns_pipeline.yml`: a pipeline with business names but no DAG |
| Expected | The dashboard shows it as missing |
| Observed | Sheet 1 of the dashboard (Run date "Latest") shows "Daily Returns and Refunds" with health NEVER_RUN, counted under "No run". For a specific date it shows NO_RUN, like every other pipeline that didn't run that day |
| Result | Pass |

![Pipelines sheet with the never-run pipeline](images/dashboard-1-pipelines.png)

### Customer pipelines: backfill

| | |
|---|---|
| Setup | `airflow_runs.py backfill-customers --start-date 2026-12-05 --end-date 2026-12-19`: for each business date `customer_source_generator`, then `customer_dimension`; then `customer_orders` for each date |
| Expected | The dimension applies every date in order; the fact builds for every date whose orders were published, and fails its upstream check where they weren't |
| Observed | 15 of 15 dimension runs succeeded: 1,029,818 customers (1,000,000 from the snapshot plus about 2,000 signups a day) in 1,128,905 versions, all rules passing. About 3,300 changes a day kept every tracked attribute, so they made no version. 13 of 15 fact runs succeeded, 10 million orders each, every order linked to a version. On 2026-12-14 and 2026-12-15 `check_upstream` failed without retries: "Daily Orders to Revenue's latest run for 2026-12-14 (...) failed, so its data for 2026-12-14 is missing or not checked". The AI triage of those runs names the upstream pipeline. Of the 21 AI variance results on the latest run of each date (the first two dates of each pipeline have too little history to compare), 18 passed; the 3 warnings are the volume drop of scenario 5 (12-17, verdict FAIL), the quarantined rows of scenario 2 (12-13, 1.5% fewer orders), and one segment's changes 7% below its median (12-11) |
| Result | Pass |

### Scenario 14: the CRM sends conflicting rows for some customers

| | |
|---|---|
| Setup | `customer_source_generator` for 2026-12-19 with `{"duplicate": 0.1}`, then `customer_dimension` and `customer_orders` for 2026-12-19 |
| Expected | Extra rows quarantined, nothing applied; `customer_orders` fails its upstream check naming the dimension run |
| Observed | `customer_changes_one_per_customer` WARN: 1,242 of 13,233 rows failed and were quarantined (the latest row per customer is kept). `customer_changes_bad_record_ratio` FAIL: "1,242 of 13,233 rows (9.386%) are bad; the limit is 2%", so `stage_changes` failed without retries and the later steps didn't run. `dq.bad_records` has the 1,242 rows, one per customer. `gold.dim_customer` and `gold.dim_customer_loads` still hold the clean 12-19 load from the backfill. `customer_orders` then failed in `check_upstream`: "Customer Dimension's latest run for 2026-12-19 (...) failed". The AI triage: source_data, "The incoming customer change feed contains duplicate customer keys ... well over the 2% bad-record limit" for the dimension, and the upstream failure for the fact |
| Result | Pass |

![Customer Orders run with the failed upstream check](images/evidence/qs-customer-orders-upstream.png)

### Scenario 15: the fact's customer version join is off by a day

| | |
|---|---|
| Setup | `customer_orders` for 2026-12-18 with `demo_logic_bug: strict_validity` (the join uses `valid_from < order_date`) |
| Expected | Amounts still reconcile; the rule that every order has its customer version fails and the fact isn't published |
| Observed | `fct_customer_orders_has_customer_version` FAIL: 64,421 of 10,000,000 orders have no customer version (the orders of customers whose new version starts that day). Every order is present once, `fct_customer_orders_reconciles` passes (50 groups of country and status match silver), and the linked versions are valid on the date. `build.validate` failed, `ai_validate` and `publish` didn't run, and `gold.fct_customer_orders` still has 10,000,000 linked orders for 12-18 from the backfill. The AI triage: transformation_logic, "The join in fct_customer_orders that attaches a customer version to each order is leaving 64,421 rows without a match" |
| Result | Pass |

![Pipelines on 2026-12-18](images/evidence/qs-date-2026-12-18.png)

## 3. Dashboard

The dashboard drills down from what needs attention to a run and its steps to a step's data quality ([README](../README.md#how-it-fits-together)). The flow was tested in a browser against the live dashboard after scenarios 14 and 15:

| Check | Result |
|---|---|
| Sheet 1 opens with Run date "Latest": stats, what needs attention, then every pipeline, worst first | Pass. 8 pipelines: 3 failed, 1 with warnings, 1 never run; 1,242 rows quarantined. What needs attention lists Customer Dimension (Check and stage customer changes), Customer Orders (Check upstream pipelines), Run Logging Demo (two steps), Daily Orders to Revenue (AI review) and Daily Returns and Refunds (has never run) |
| The new pipelines appear without a dashboard change | Pass. Customer Dimension, Customer Orders and CRM Source System (simulated) show with their business names, health and AI triage |
| Clicking a row opens sheet 2 for that pipeline, with the steps that need attention first | Pass. Customer Orders: the 12-19 run, FAILED, with Check upstream pipelines first and its error |
| The Step picker lists the chosen pipeline's steps | Pass. For Customer Orders: All, then its 7 steps in pipeline order |
| Clicking a step opens sheet 3 for that step | Pass. Customer Dimension, Check and stage customer changes: 10 rules (8 passed, 1 warned, 1 failed), 1,242 rows quarantined, the AI triage and the quarantined rows |
| Picking a date shows each pipeline's run that day | Pass. 2026-12-18: Customer Orders failed in Validate customer orders (scenario 15). 2026-12-14: Daily Orders to Revenue failed in Cleanse and conform orders (scenario 3) and Customer Orders in Check upstream pipelines |
| No visual or picker shows a SQL error | Pass |

Sheet 1 with Run date "Latest":

![Pipelines](images/dashboard-1-pipelines.png)

Sheet 2 after clicking Customer Dimension, and sheet 3 after clicking its failed step:

![Pipeline run](images/dashboard-2-pipeline-run.png)

![Data quality](images/dashboard-3-data-quality.png)

2026-12-14 on sheet 1, where the orders failure carries through to Customer Orders:

![Pipelines on 2026-12-14](images/evidence/qs-date-2026-12-14.png)

**Sorting and visual IDs.** A table whose sort was changed in a new dashboard version kept its old sort in the viewer: the SQL QuickSight sent (from `sys_query_history`) still ordered by the old columns. A new visual ID fixed it, so `dashboard.py` now gives each visual an ID that includes a hash of its configuration.

**The picker error, and its fix.** In the first version of the dashboard, opening the Pipeline picker failed with GENERIC_SQL_EXCEPTION. Redshift's query history showed the failing query: QuickSight's row-count probe, `SELECT "table", "tbl_rows" FROM "svv_table_info" WHERE "table" IN (...)`, failed with "permission denied for relation svv_table_info". Granting the real system view would let the dashboard user see every table name and row count in the database. Instead, `obs_reader_meta.svv_table_info` is an empty view with the same columns, first on the dashboard user's search path. The probe now returns no rows, the pickers work, and the user still can't read the real view.

## 4. Gold reconciles with silver

For every published date, the order count and revenue in `gold.daily_sales` equal the same totals computed from `silver.orders` (orders that weren't cancelled):

| Order date | Gold orders | Silver orders | Gold revenue | Silver revenue |
|---|---|---|---|---|
| 2026-12-05 | 9,298,940 | 9,298,940 | 14,793,763,328.43 | 14,793,763,328.43 |
| 2026-12-06 | 9,300,276 | 9,300,276 | 14,779,133,334.38 | 14,779,133,334.38 |
| 2026-12-07 | 9,300,606 | 9,300,606 | 14,788,201,898.51 | 14,788,201,898.51 |
| 2026-12-08 | 9,300,776 | 9,300,776 | 14,793,237,275.57 | 14,793,237,275.57 |
| 2026-12-09 | 9,300,488 | 9,300,488 | 14,792,388,879.87 | 14,792,388,879.87 |
| 2026-12-10 | 9,301,003 | 9,301,003 | 14,793,038,073.54 | 14,793,038,073.54 |
| 2026-12-11 | 9,301,192 | 9,301,192 | 14,787,880,119.23 | 14,787,880,119.23 |
| 2026-12-12 | 9,299,951 | 9,299,951 | 14,787,388,401.42 | 14,787,388,401.42 |
| 2026-12-13 | 9,161,747 | 9,161,747 | 14,573,189,649.15 | 14,573,189,649.15 |
| 2026-12-16 | 9,299,429 | 9,299,429 | 14,797,690,914.45 | 14,797,690,914.45 |
| 2026-12-17 | 2,789,520 | 2,789,520 | 4,440,143,806.85 | 4,440,143,806.85 |
| 2026-12-18 | 9,300,548 | 9,300,548 | 19,688,627,831.09 | 19,688,627,831.09 |
| 2026-12-19 | 9,283,751 | 9,283,751 | 14,771,031,684.41 | 14,771,031,684.41 |

`gold.fct_customer_orders` matches silver too: for each of the same 13 dates its order count and amount equal `silver.orders`' (all statuses), 122,832,593 orders in total, and every order has a customer version.

The 12-14 and 12-15 dates are missing on purpose (scenarios 3 and 4). The 12-17 (volume drop) and 12-18 (pence) dates reconcile because silver carries the same problems as gold. Only the AI checks flag them.

Revenue sums local currencies across countries, so it works as a checksum here, not as a business total.

## 5. Security checks

| Check | Result |
|---|---|
| The QuickSight database user reads the dashboard views | `obs.dash_*`: OK. `obs.run_events`: "permission denied for relation run_events". `dq.bad_records`: "permission denied for relation bad_records". `silver.orders`: "permission denied for schema silver". `pg_catalog.svv_table_info`: "permission denied"; its row-count probe reads the empty stand-in |
| The QuickSight network path is limited | The VPC connection's security group allows outbound traffic only to the Redshift security group on 5439, and Redshift allows it in only on 5439 (stack tests and CloudFormation diff) |
| The QuickSight user's password never appears in SQL text or templates | It's generated by Secrets Manager. `warehouse.py setup` sends an MD5 hash, and a test checks that the plain password isn't in any statement |
| The model never sees rows | Transcripts contain aggregates only (for example, 247 facts for drift). Source values that aren't simple words are replaced by labels, and the raw values go to a separate data section (unit test) |
| The pipeline role is scoped | The MWAA role's Redshift, S3 and Bedrock permissions are limited to the PoC's workgroup, buckets and model (stack tests) |

## 6. Observations

- The first `orders_source_generator` run after an MWAA update had 2 of its 20 part tasks retried with no error message. Both succeeded on retry, and later runs had no retries. This matches workers restarting after the update.
- Runs made before the SDK recorded run parameters (Phase 6) had their parameters filled in from the Airflow API with `airflow_runs.py record-run-params`, so the dashboard shows their business dates.
- AI verdicts depend on the model. The scenario verdicts above were stable across the runs made during testing, but the AI rules stay advisory (`warn`) by default for this reason.

## How to reproduce

Run the scenarios as in [runbook.md](runbook.md#5-demo-script), then:

```sql
-- One row per run: business date, status, data quality and triage
select run_date, status, dq_status, rules_failed, rules_warned, bad_records, triage_category, triage_summary
from obs.dash_runs where pipeline_id = 'orders_pipeline' order by start_ts;

-- Latest result of each rule in a run
select step_id, rule_id, severity, status, ai_verdict, cached, rows_failed, coalesce(ai_summary, message)
from obs.dash_dq_results where pipeline_run_id = '<pipeline_run_id>' and is_latest = 1 order by step_id, rule_id;

-- Gold against silver
select g.order_date, sum(g.order_count), max(s.n), sum(g.revenue), max(s.rev)
from gold.daily_sales g
join (select order_date, count(*) as n, sum(amount) as rev from silver.orders where status <> 'cancelled' group by 1) s using (order_date)
group by 1 order by 1;
```
