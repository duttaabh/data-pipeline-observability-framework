# Data Pipeline Observability Framework: PoC Plan

Related docs: [er-diagram.md](er-diagram.md) (tables and views), [data-quality-rules.md](data-quality-rules.md) (rule specification), [ai-validation.md](ai-validation.md) (AI validator design).

## 1. Goal and scope

Build sample code in AWS for a shared observability framework for data pipelines orchestrated by Amazon MWAA:

- **Run logging SDK:** status, timings, record counts and log links for every pipeline step.
- **Data quality SDK:** deterministic and AI-based rules, defined as data in a rules inventory.
- **AI validator:** its own pipeline step. It checks overall data integrity, logic adherence and trends at dataset level, using Amazon Bedrock on-demand inference. It never validates individual rows.
- **Bad records table:** rows that fail rules never reach silver or gold.
- **Job inventory:** maps technical pipeline and step names to business names.
- **Pipeline dashboard and data quality report.**

In scope: one sample pipeline (orders), Source → S3 bronze → Redshift silver → dbt → Redshift gold, orchestrated by one MWAA DAG.

Out of scope for the PoC: ESI ingestion, Glue jobs, an API layer in front of the store, alerting. The SDK is packaged so Glue jobs can use it later.

## 2. Decisions

| Topic | Decision |
|---|---|
| Region and account | Set per checkout in `deploy.env` (AWS profile, region, stack name), read by every script and the CDK app. First deployment: us-east-2 |
| Orchestrator | New provisioned MWAA environment, Airflow 3.3.1 (Python 3.12) |
| Infrastructure as code | AWS CDK (Python), new VPC |
| Observability store | Redshift Serverless, schema `obs`: inventory, rules, run stats and logs, DQ stats and logs |
| Bad records | Redshift table `dq.bad_records` |
| Transformations | Open-source dbt-core + dbt-redshift for silver → gold |
| AI validator | Its own step, before `publish`. Dataset-level checks only, Bedrock on-demand (Converse API), no batch inference |
| AI model | Claude Sonnet 5.5 through the US cross-Region inference profile (`us.anthropic.claude-sonnet-5-5`). The model ID is configuration (`obs:bedrockModelId`); the Phase 1 smoke test confirms access |
| Data volume | 10 million rows per daily run, 7-day backfill for the variance baseline (see 3.1). Configurable: `obs:ordersRowsPerDay`, `obs:ordersBackfillDays` |
| Redshift capacity | 8 base RPUs, scaling up to 16. Configurable: `obs:redshiftBaseCapacity`, `obs:redshiftMaxCapacity` |
| AI rule severity | Default `warn`. Individual rules can be raised to `error` to block `publish` |
| SDK access | The SDK writes directly through the Redshift Data API. No API layer in the PoC |
| Dashboard | QuickSight on Redshift views |

No blocking open decisions.

## 3. Architecture

```
MWAA (Airflow 3.3.1), region from deploy.env
└─ DAG orders_pipeline   (business name: "Daily Orders to Revenue")
   1. read_from_source    S3 source → S3 bronze (partitioned by run date)
   2. cleanse_conform     bronze → staging → silver.orders
                                         └→ dq.bad_records (rows failing row-level rules)
   3. aggregate (task group)
        dbt_build         dbt-core: silver → gold_audit.daily_sales
        validate          deterministic rules on gold_audit
   4. ai_validate         dataset-level AI checks on staging, silver and gold_audit (Bedrock on-demand)
   5. publish             gold_audit → gold.daily_sales, only if no ERROR-severity failures

Every step:          run logging SDK (Airflow callbacks) → obs.run_events, obs.run_logs
Rule-running steps:  data quality SDK → obs.dq_stats, obs.dq_logs

Redshift Serverless
  obs:      job_inventory, dq_rules, run_events (+ run_stats view), run_logs, dq_stats, dq_logs
  dq:       bad_records
  data:     staging, silver, gold_audit, gold
        ▼
QuickSight: Pipelines → Pipeline run → Data quality, drill-down (with clickable log links)
```

### 3.1 Data volume and where the work runs

Each pipeline run loads one day of orders: **10 million rows by default**. The volume is set by `obs:ordersRowsPerDay` in `infra/cdk.json` and can be overridden per run with a DAG parameter; local tests use a few thousand rows.

- **Source extract.** Gzip CSV with a header row, split into 20 part files of 500,000 rows each. Measured: about 38 MB uncompressed and 8.7 MB compressed per part, so about 760 MB and 175 MB per day. CSV keeps the "load as text, then check types" design in 4.4, and multiple files let Redshift COPY load in parallel.
- **MWAA workers only orchestrate.** A `mw1.small` worker has 1 vCPU and 2 GB of memory, so no task pulls the data into Python:
  - `read_from_source` copies the part files from the source bucket to bronze with S3 server-side copies.
  - `cleanse_conform` runs a Redshift COPY, then SQL for the rule checks, the bad-record split and the MERGE into silver.
  - dbt runs SQL in Redshift. The gold model is incremental and only replaces the run date.
  - Data quality checks and AI validator inputs are aggregates computed in Redshift.
- **Data generator.** A separate DAG, `orders_source_generator`, writes one day of source files for a given date, with optional defects, then a `_manifest.json` that marks the extract complete. It runs as one mapped task per part file. Rows are generated with the Python standard library in 50,000-row chunks (about 9 seconds and 46 MB of memory per part), so nothing extra is installed on MWAA. Output is deterministic for a date and seed. The same code runs locally at small volume for tests.
- **History for `ai_variance`.** Before the demo scenarios, the pipeline is backfilled for 7 days (`obs:ordersBackfillDays`; about 70 million rows in silver) so variance checks have a baseline. `scripts/airflow_runs.py backfill-orders` runs it day by day, oldest first, generating then loading each day. Each scenario run adds another day.
- **Measured on AWS (one 10-million-row day, 8 RPUs, `mw1.small`).** Generating the extract: about 4.5 minutes (20 parts, limited by the worker's 5 concurrent tasks). The pipeline: about 66 seconds end to end: `read_from_source` 6 s, `cleanse_conform` (COPY and MERGE of 10 million rows) 31 s, `dbt_build` 19 s, `publish` 9 s. Gold matched silver exactly for every country.
- **Measured with the Phase 4 rules (10-million-row days, 8 RPUs).** `cleanse_conform` takes 39 to 44 seconds with the 11 rules, up from 21 to 31: the single pass that tags every row with the rules it fails takes about 12 seconds, and the step now also reloads the 1 million customers. `aggregate.validate` takes 9 to 12 seconds. A clean day runs in about 90 seconds end to end. Scenario results on AWS:
  - **Scenario 1** (2026-12-12, clean): all 15 rules pass, 10,000,000 rows loaded.
  - **Scenario 2** (2026-12-13, 0.5% null customers, 0.5% unknown customers, 0.5% negative amounts, 0.2% duplicates): 169,379 rows (1.69%) quarantined to `dq.bad_records`, 9,850,350 loaded; staged = loaded + quarantined exactly; gold published.
  - **Scenario 3** (2026-12-14, 4% unknown statuses and 3% bad currencies): 6.876% bad, so `orders_bad_record_ratio` failed `cleanse_conform` on its first attempt with no retry. The 687,634 bad rows are in `dq.bad_records`; silver and gold have no rows for the date; later steps didn't run.
  - **Scenario 4** (2026-12-15, `amount` renamed to `order_amount`): `orders_schema` failed after reading only the two files' headers; nothing was copied into staging.
  - **Scenario 6** (2026-12-12 re-run with `demo_logic_bug: include_cancelled`): `daily_sales_reconciles` failed for all 10 countries (gold revenue 15.90 billion vs 14.79 billion from silver), `publish` didn't run, and `gold.daily_sales` kept the earlier correct rows. `gold_audit.daily_sales` holds the buggy build for that date until the date is run again.
- **Measured with the Phase 5 AI checks (10-million-row days, Claude Sonnet 5.5).** `ai_validate` takes about 50 seconds for the four checks: most of it is the profile SQL; each Bedrock call takes 1.5 to 6 seconds and uses 2,500 to 7,500 tokens. `ai_triage` takes 11 to 17 seconds, and makes no Bedrock call for a clean run. A clean day now runs in about 2.5 minutes end to end. Scenario results on AWS:
  - **Clean day** (2026-12-16): all four AI checks PASS; no triage.
  - **Scenario 5** (2026-12-17, 3 million rows): `daily_sales_variance` verdict FAIL, status WARN (severity `warn`): order count down about 70% in every country, "incomplete data, not a real change". Published; triage: `source_data`, "the source extract appears incomplete".
  - **Scenario 7** (2026-12-16 re-run with `demo_logic_bug: avg_per_customer`): the deterministic rules pass; `daily_sales_logic` verdict FAIL, status WARN: "avg_order_value is computed as revenue divided by distinct customers rather than by order_count". Published (advisory); triage: `transformation_logic`.
  - **Scenario 8** (2026-12-18, GB amounts in pence): `value_range` passes; `orders_distribution_drift` (GB p50 ratio 99.9) and `daily_sales_variance` (GB revenue about 100 times its history) both give FAIL verdicts. Triage: `source_data`, "most likely in pence instead of pounds".
  - **Scenario 9** (2026-12-19, 3% null customers from BR only): 17,757 rows quarantined; `orders_integrity` WARN: "all 17,757 quarantined rows come from country BR (2.964% quarantine rate) while every other country has 0%". Triage points to the BR feed.
  - **Scenario 10** (scenario 7 again with `daily_sales_logic` at severity `error`): the cached verdict (no Bedrock call) became a FAIL status, `ai_validate` failed, `publish` didn't run, and gold kept the correct rows. Triage: "caught by the AI logic check, nothing was published".
  - **Scenario 11** (2026-12-16 re-run with `demo_ai_error: true`): all four AI checks recorded ERROR ("The provided model identifier is invalid"), the run succeeded and published. Triage: `configuration`, "the data loaded and published normally, but it wasn't reviewed by the AI checks".
  - **Scenario 3 triage** (2026-12-14 re-run): `cleanse_conform` failed on the bad-row ratio; `ai_triage` still ran: `source_data`, "mainly invalid status values (399,612) and malformed currency codes (299,986) ... spread across all countries and channels, which points to an upstream source issue".
  - The first version of the drift check pooled the baseline days, so the cents day (12-18) made the next day's GB amounts look 94% too low. The baseline is now the median of the daily values; re-checked on AWS, 12-19 passes and 12-18 still fails.
- **Why scenario 7 changed.** The plan first used a dbt model that groups by UTC date. That bug changes the per-date totals, so the deterministic `aggregate_reconciliation` already fails it (like scenario 6) and `ai_validate` never runs. A bug that keeps every reconciled total right (`avg_order_value` per customer) is the case only the AI logic check can catch.
- **Dashboard on AWS (Phase 6).** Both sheets load in QuickSight on direct query; the six views take 1.5 to 5 seconds each as the QuickSight user. All the scenario runs are visible by business date: the failed bad-ratio day (12-14), the volume drop (12-17), the pence day (12-18), the BR day (12-19), the logic-bug and forced-Bedrock-error reruns of 12-16, each with its triage summary. **Scenario 13:** the inventory has a returns pipeline with no DAG (`config/inventory/returns_pipeline.yml`), and the dashboard shows it as NEVER_RUN under "Never run (missing)".
- **Redshift capacity.** 8 base RPUs for faster COPY and MERGE, with maximum capacity capped at 16 RPUs to limit cost (`obs:redshiftBaseCapacity`, `obs:redshiftMaxCapacity`). A 4-RPU workgroup that scales up never scales back down to 4, so 8 is the more predictable starting point at this volume.

## 4. Components

### 4.1 SDK (`obs_sdk`)

- A Python wheel, installed on MWAA from `plugins.zip` through `requirements.txt`. `cdk synth` builds it reproducibly from `sdk/`, so MWAA is only updated when the SDK changes. Glue jobs can install the same wheel later.
- Writes to Redshift through the Data API, which uses IAM credentials (no passwords) and needs no direct network connection to Redshift.
- Storage sits behind a backend interface. The PoC uses the Redshift Data API backend; unit tests use an in-memory backend.
- A logging failure never fails a task: the SDK writes a warning and the task continues.
- A data quality failure with ERROR severity fails the task with `AirflowFailException`, so Airflow doesn't retry a task whose input data hasn't changed.

### 4.2 Run logging

- A helper sets the Airflow task callbacks (`on_execute`, `on_success`, `on_failure`, `on_retry`) once in `default_args`, so every task is logged whatever operator it uses. DAG-level callbacks record pipeline-level status.
- Tasks report their own record counts with one call: `log_metrics(context, records_read=..., records_inserted=..., records_updated=..., records_rejected=...)`.
- Writes are insert-only. Each event (started, metrics, succeeded, failed, retry) is a new row in `obs.run_events`. The `obs.run_stats` view turns these into one row per step attempt and joins the inventory for business names. Insert-only avoids UPDATE conflicts in Redshift when parallel tasks write at the same time. A step with a start event but no end event shows as stuck.
- dbt: after `dbt build`, the SDK parses `run_results.json` and logs each model under the dbt step with its status, duration and rows affected.
- Log links go to `obs.run_logs` (see 4.7).

### 4.3 Deterministic data quality rules

| Rule type | Scope | Runs in | Default action |
|---|---|---|---|
| `schema_validation`: incoming file columns (names, count, order) match the contract | batch | cleanse_conform | fail |
| `type_check`: value can be cast to its declared type | row | cleanse_conform | quarantine |
| `not_null`: no NULLs in NOT NULL columns | row | cleanse_conform | quarantine |
| `referential_integrity`: key exists in the reference table (e.g. `customer_id` in `silver.customers`) | row | cleanse_conform | quarantine |
| `duplicate_key` | row | cleanse_conform | quarantine extra copies |
| `accepted_values`, `value_range`, `regex` | row | cleanse_conform | quarantine |
| `source_to_target_count`: staging rows = silver rows + quarantined + removed duplicates | batch | cleanse_conform | fail |
| `bad_record_ratio`: quarantined rows stay at or below X% | batch | cleanse_conform | fail |
| `aggregate_reconciliation`: gold totals match totals recomputed from silver | batch | validate | fail |
| `custom_sql` | either | any | configurable |

- Rules are converted to SQL and run in Redshift through the Data API. All batch-scope rules for a table run as one combined query.
- Every rule type, its parameters, and the YAML format are specified in [data-quality-rules.md](data-quality-rules.md).
- Severity and action are set per rule.

### 4.4 Bad records and write-audit-publish

`cleanse_conform` runs these steps:

1. Check the header of every bronze part file against the contract (`schema_validation`). Only the start of each gzip file is read. If any file fails, stop before loading anything.
2. COPY all part files for the run date into a staging table where every column is VARCHAR, so bad values can't break the load.
3. Run one SQL pass that tags each row with the IDs of the row-level rules it fails.
4. If the share of bad rows is above the `bad_record_ratio` threshold, fail the step and leave silver untouched. The bad rows are still written to `dq.bad_records` for investigation.
5. Otherwise, in one transaction, MERGE the good rows into `silver.orders` (this produces the inserted and updated counts) and write the bad rows to `dq.bad_records`.
6. Run `source_to_target_count` to confirm no rows were lost.

`dq.bad_records` is one table shared by all pipelines. It holds: run ID, pipeline, step, source table, the original row as SUPER (JSON), failed rule IDs, failure reasons, and `status` (new, reprocessed, ignored).

Gold uses write-audit-publish: dbt builds into `gold_audit`, `validate` and `ai_validate` check it, and `publish` copies to `gold` only if no ERROR-severity rule failed. Consumers read only `gold`.

### 4.5 AI validator step

`ai_validate` runs dataset-level checks. The SDK computes every input in SQL or reads it from metadata; the model never sees raw rows. Code does the arithmetic, and the model judges and explains.

**Validation checks** (each produces PASS, WARN or FAIL):

| Rule type | Question it answers | Inputs | When it runs | Example it catches |
|---|---|---|---|---|
| `ai_logic_adherence` | Does the transformation logic match the business definition? | Compiled dbt SQL, business definition and column descriptions from the inventory, upstream table schemas | When the SQL or definition changes. Otherwise the cached result is reused | `avg_order_value` divided by distinct customers while the definition says per order; AVG where the definition says SUM; a join that can duplicate orders |
| `ai_integrity_review` | Is every difference between layers accounted for? | Row counts, distinct keys, measure totals and null rates for staging, silver and gold_audit; quarantine counts by rule and by source attributes; deterministic rule results | Every run | Silver revenue 1% below staging with no quarantined rows to explain it; all quarantined rows come from one country's feed, which points to an upstream problem |
| `ai_variance` | Is the change against history a real problem? | Current metrics vs the last N published days: percent change against the median, z-scores, same-weekday comparison; calendar context (weekends, month end, and holidays from the rule's params) | Every run | Volume down 70% on a normal weekday; order count up 20% while revenue stays flat |
| `ai_distribution_drift` | Have value sets or numeric distributions shifted in a way the rules don't cover? | Top-N value frequencies per categorical column and percentiles per numeric column, vs a baseline | Every run | Amounts 100x higher for one country (cents instead of dollars) but still inside the allowed range; a new status value, "refunded", that the business definition doesn't mention |

**Failure triage** (no pass/fail verdict): the `ai_triage` teardown task runs at the end of every run, and calls the model only when a step failed or a rule didn't pass. It gets the step statuses and errors, the rule results that didn't pass, the bad-record breakdown and recent run history, and writes a plain-language summary of the likely cause to `obs.run_triage` for the dashboard.

**Guardrails**

- Output follows a JSON schema (Bedrock structured outputs): verdict, confidence, and findings with evidence.
- Each finding must cite metric names from the input. The SDK drops findings that cite metrics it didn't provide.
- Data values in the input, such as top categorical values, come from source data. They're truncated and passed in a separate data section that the prompt tells the model to treat as data only. The model's output can only produce a result row; it can't trigger any other action.
- Temperature 0. The model ID, prompt version and a hash of the input are stored with each result.
- The full request and response are saved to S3 and linked in `obs.dq_logs`.
- A Bedrock error records ERROR for that check and the step continues.

**Throughput.** A run makes about five calls, so on-demand quotas aren't a concern. The SDK still uses the US cross-region inference profile, adaptive retries with backoff, and a concurrency limit. `ai_logic_adherence` calls the model only when its inputs change.

**Why not batch inference.** A batch job needs at least 100 records, and its completion time varies (24-hour default timeout, up to 168 hours, with on-demand traffic taking priority). Batch would only make sense later if AI checks from many pipelines were pooled into one scheduled job.

**Placement.** On-demand checks take seconds, so `ai_validate` runs before `publish` and the severity setting decides: `warn` (default) records findings and `publish` goes ahead; `error` blocks `publish`.

### 4.6 dbt

- dbt-core 1.12.8 and dbt-redshift 1.11.2 are installed into a separate virtualenv on the workers by an MWAA startup script (AWS's documented pattern), which keeps dbt's dependencies from clashing with Airflow's. This is dbt Core v1, licensed Apache 2.0. dbt v2 (PyPI package `dbt`) has a proprietary license, so the PoC doesn't use it.
- dbt authenticates with the MWAA execution role (`method: iam_role`), the same database identity the Data API uses.
- The project lives in `dags/dbt/`. The task copies it to `/tmp` before running, because dbt writes `target/` and `logs/`. AWS's sample DAG uses Airflow 2 imports; ours uses the Airflow 3 equivalents.
- dbt connects directly to Redshift on port 5439, so Redshift Serverless sits in the MWAA VPC with a security group rule allowing MWAA. No secrets in `profiles.yml`.
- After each run, `dbt.log`, `run_results.json` and `manifest.json` are uploaded to S3 (the `/tmp` copy is deleted) and linked in `obs.run_logs`. The compiled SQL from the same run feeds `ai_logic_adherence`.
- Rules stay in `obs.dq_rules` as the single source; they aren't duplicated as dbt tests.

### 4.7 Stats and log links

Run results and data quality results each have a stats table and a log links table:

- Run: `obs.run_stats` (view over `obs.run_events`) and `obs.run_logs`.
- Data quality: `obs.dq_stats` and `obs.dq_logs`.

| Log type | Source | What is stored |
|---|---|---|
| `airflow_ui` | MWAA Airflow UI | Link to the task attempt's log in the MWAA web UI |
| `cloudwatch` | MWAA task log group (`airflow-<env>-Task`) | CloudWatch console link to the attempt's log stream |
| `dbt_log`, `dbt_artifacts` | `dbt.log`, `run_results.json`, `manifest.json` in S3 | S3 console links |
| `redshift_query` | Data API statement for a deterministic rule | Redshift query ID and the SQL text |
| `ai_transcript` | Bedrock request and response for an AI check, saved as JSON in S3 | S3 console link |

- Links are console URLs, not presigned URLs. They don't expire, but readers need console access.
- MWAA task logging must be enabled (INFO level) for the CloudWatch links to work.
- URL formats verified on AWS in Phase 2: the Airflow UI link uses the web server URL MWAA provides, and the CloudWatch link opens the attempt's log stream.

### 4.8 Dashboard

QuickSight datasets on Redshift views (`sql/views/030_dashboard_views.sql`), in direct query mode, built by `scripts/dashboard.py`. The dashboard drills down, one level per sheet, so no sheet shows everything at once:

Each sheet starts with a row of stats for what's selected (for example failed pipelines, run duration, failed and retried attempts, rows rejected, AI findings, rows quarantined).
1. **Pipelines** (`obs.dash_attention`, `obs.dash_pipeline_days`): first **What needs attention**, one row per pipeline that failed, warned, didn't run or is running on the chosen run date and per step of its run to look at (failed, rules failed, retried, rule warnings), with the problem's details. Then every pipeline, worst first, with health, status, duration, SLA, data quality, AI findings, bad records, runs that day and the AI triage. The default date, "Latest", is each pipeline's most recent run. Pipelines in the inventory with no run show as NEVER_RUN (Latest) or NO_RUN (a date). Clicking a row opens the pipeline's run. This scales to hundreds of pipelines: the attention table lists only the ones with a problem, and every table pages at 100 rows.
2. **Pipeline run** (`obs.dash_runs`, `obs.dash_step_attempts`): the selected run and its step attempts, the ones that need attention first, with record counts, errors and log links. Clicking the run opens its data quality; clicking a step opens that step's.
3. **Data quality** (`obs.dash_dq_results`, `obs.dash_triage`, `obs.dash_bad_records`): rule results (latest evaluation of each rule, failures first), the AI triage and the quarantined rows, for every step or the one picked.
Three parameters carry the selection: Run date (default "Latest"), Pipeline (default "All") and, on sheets 2 and 3, Step (default "All"; its list follows the Pipeline picker, from `obs.dash_step_choices`). Sheets 2 and 3 show the latest run of the selected pipelines for the selected date: with "Latest" each pipeline's latest run, with a date its latest run that day (re-runs of a day are counted in "Runs that day"). The views carry the keys for this: `run_date_key`, `run_key`, `is_latest_run` and `is_latest_for_date`. Each run's business date and parameters come from `obs.run_info`, which `obs_sdk` records when a task starts.
Access: QuickSight reaches the private workgroup through a QuickSight VPC connection whose security group may only reach Redshift on 5439. It connects as `quicksight_reader`, whose role `obs_reader` can read the `obs.dash_*` views and nothing else (verified: it's denied on `obs.run_events`, `dq.bad_records` and `silver`). The password is generated in Secrets Manager and passed to QuickSight by the script, never written to a template.

## 5. Redshift data model

| Table | Grain | Key | Main columns |
|---|---|---|---|
| `obs.job_inventory` | One row per pipeline step | `pipeline_id`, `step_id` | Pipeline business name, description, owner, domain, schedule, SLA, criticality. Step business name, description, order, type (python, sql, dbt_model, ai), target table, business definition, active |
| `obs.dq_rules` | One row per rule | `rule_id` | `pipeline_id`, `step_id`, table, rule name, category (deterministic, ai), rule type, scope, columns, params (SUPER), severity, action, enabled, version |
| `obs.run_events` | One row per event | `event_id` | `pipeline_run_id`, `pipeline_id`, `step_id`, attempt, parent step (for dbt models), event type, timestamp, record counts, error message |
| `obs.run_stats` (view) | One row per step attempt | `pipeline_run_id`, `step_id`, attempt | Business names, status, start, end, duration, record counts, error, Airflow UI and CloudWatch log links, registered flag |
| `obs.pipeline_run_stats` (view) | One row per pipeline run | `pipeline_run_id` | Business name, status, start, end, duration, SLA breached, steps expected and run, retried and failed attempts |
| `obs.pipelines` (view) | One row per pipeline | `pipeline_id` | Pipeline attributes from the inventory, step count |
| `obs.run_logs` | One row per link | `pipeline_run_id`, `step_id`, attempt, log type | URL |
| `obs.dq_stats` | One row per rule evaluation | `dq_result_id` | Run, step, attempt, rule, table, status (PASS, FAIL, WARN, ERROR), observed vs expected, rows checked, failed, quarantined. For AI checks: verdict, confidence, summary, findings (SUPER), model ID, prompt version, input hash, cached flag. Evaluated at |
| `obs.dq_logs` | One row per link | `dq_result_id`, log type | URL or reference |
| `dq.bad_records` | One row per bad row | | See 4.4 |

- Redshift doesn't enforce primary keys, so the loader validates uniqueness and replaces each pipeline's rows in one transaction. Steps removed from a file disappear from the table.
- Pipelines get their permissions through the database role `obs_pipeline` (insert into the event and log tables, read the inventory and views). `scripts/warehouse.py setup` grants it to the MWAA execution role's database user, `IAMR:obs-poc-mwaa-execution`.
- Inventory and rules are written as YAML in the repo and loaded by a script, so every change is reviewed in Git.
- A unit test fails the build if any DAG task has no inventory entry. At run time, a task without an entry is still logged and flagged as unregistered.

## 6. Demo scenarios (acceptance tests)

| # | Scenario | Expected result |
|---|---|---|
| 1 | Clean data | All checks pass, gold published |
| 2 | Some bad rows (nulls, unknown customer, negative amounts, duplicates) | Bad rows go to `dq.bad_records`, the rest load, counts reconcile, pipeline completes |
| 3 | Bad rows above the threshold | `cleanse_conform` fails, silver untouched, later steps don't run, triage summary explains the cause |
| 4 | A source column is renamed | `schema_validation` fails before anything loads |
| 5 | Volume drop or distribution shift | Deterministic rules pass, `ai_variance` warns |
| 6 | dbt model includes cancelled orders | `aggregate_reconciliation` fails, gold isn't published |
| 7 | dbt model computes `avg_order_value` per customer instead of per order | Totals still match, `ai_logic_adherence` flags it |
| 8 | One country's amounts arrive in cents | Values stay inside the allowed range, `ai_distribution_drift` flags the unit change |
| 9 | All quarantined rows come from one country | `ai_integrity_review` points to that country's feed |
| 10 | An AI rule set to `error` returns FAIL | `publish` doesn't run |
| 11 | Bedrock call fails (forced) | AI check records ERROR, pipeline continues |
| 12 | Task error and retry | Each attempt is logged with its error and log links |
| 13 | A pipeline in the inventory never runs | Dashboard shows it as missing |
| 14 | The CRM sends conflicting rows for some customers (customer pipelines) | Extra rows quarantined, `customer_dimension` stops at the bad-row limit and applies nothing; `customer_orders` for that date fails its upstream check, naming the dimension run |
| 15 | The fact's customer version join is off by a day (`valid_from < order_date`) | Amounts still reconcile; the rule that every order has its customer version fails and the fact isn't published |

## 7. Repo layout

```
sdk/src/obs_sdk/
  inventory/        business-name lookup
  run_logging/      Redshift writer, Airflow callbacks, dbt run_results parser, log link builders
  data_quality/     rule-to-SQL conversion, Redshift engine, bad-row split, deterministic rules
  ai_validator/     profile and reconciliation SQL, checks, prompts (versioned), output schemas,
                    Bedrock client, result cache, transcript writer
  backends/         redshift_data, memory (tests)
sdk/tests/
dags/orders_pipeline.py
dags/dbt/orders_dbt/           dbt project + profiles.yml (no secrets)
config/inventory/*.yml         loaded into obs.job_inventory
config/dq_rules/*.yml          loaded into obs.dq_rules
config/calendar.yml            weekends, month end, holidays for ai_variance
sql/ddl/                       obs, dq, staging, silver, gold_audit, gold
sql/views/                     run_stats and dashboard views
dags/orders_source_generator.py source data generator DAG (mapped task per part file)
dags/orders_lib/               generator (with defect flags), reference data, pipeline steps and SQL
infra/                         CDK: network, storage, redshift, mwaa
scripts/                       build wheel + plugins.zip, upload, load YAML config
docs/                          this plan, architecture, runbook
```

## 8. Build phases

| Phase | Work | Done when |
|---|---|---|
| 1. Infrastructure (verified on AWS) | VPC (2 private subnets, S3 gateway endpoint, 1 NAT gateway), S3 buckets (source, bronze, MWAA files with versioning, logs and artifacts), Redshift Serverless, MWAA with dbt startup script, IAM roles | A smoke-test DAG runs `SELECT 1` through the Data API, passes `dbt debug`, and makes one Bedrock Converse call in the deployment region |
| 2. Inventory and run logging (verified on AWS) | `obs` DDL, YAML loader, callbacks, `run_events` → `run_stats`, log links | A test DAG shows success, failure and retry with business names and working Airflow UI and CloudWatch links |
| 3. Sample pipeline (verified on AWS) | Data generator DAG (10 million rows per day in 20 gzip CSV parts), steps 1, 2, 3 and 5 including dbt and write-audit-publish, dbt artifacts uploaded and linked, 7-day backfill | A 10-million-row day loads end to end; gold fills up; per-step and per-model counts, step durations and dbt log links appear |
| 4. Deterministic rules and bad records (verified on AWS) | Rule-to-SQL conversion, bad-row split, reconciliation, severity handling, `dq_stats` and `dq_logs`, `aggregate.validate` step, `warehouse.py load-rules` | Scenarios 2, 3, 4 and 6 behave as listed |
| 5. AI validator step (verified on AWS) | Profile and reconciliation SQL, the four checks, failure triage, guardrails, caching, transcripts | Scenarios 3 (triage), 5, 7, 8, 9, 10 and 11 behave as listed |
| 6. Dashboard (verified on AWS) | Views and QuickSight | All scenarios visible with business names and clickable log links |
| 7. Docs (done) | README, [runbook](runbook.md) and [test evidence](test-evidence.md) | Covers deploy, demo, teardown, and adding a new pipeline |
| 8. More pipelines (verified on AWS) | CRM generator, `customer_dimension` (SCD type 2, write-audit-publish of the whole dimension), `customer_orders` (dbt fact, upstream check on both pipelines), their inventory and rules | Scenarios 14 and 15 behave as listed; the dashboard shows all pipelines with no change to it |

## 9. Networking, security and cost

**Networking**
- MWAA runs in two private subnets. Redshift Serverless is in the same VPC; dbt reaches it on port 5439 through a security group rule from the MWAA security group.
- S3 traffic uses a gateway endpoint. One NAT gateway covers Bedrock, the Redshift Data API, STS, CloudWatch and Secrets Manager.

**IAM**
- MWAA execution role, limited to: the PoC buckets; the Redshift workgroup (Data API and `GetCredentials`); Bedrock `InvokeModel` on the chosen inference profile and the foundation model it routes to.

**Cost**
- MWAA bills every hour the environment exists, even when no DAGs run. It is the largest PoC cost.
- Redshift Serverless bills only while queries run. Each 10-million-row run keeps it busy for a few minutes; the 7-day backfill and the scenario runs add up to roughly an hour or two of compute (estimate). Each log write also wakes it briefly.
- Storage grows by one day of orders per run (about 70 million rows after the backfill); Redshift managed storage for this is a few GB.
- The NAT gateway bills hourly.
- Bedrock bills per token. About five calls per run, with `ai_logic_adherence` cached, keeps this small.

## 10. After the PoC

- Glue jobs using the same SDK wheel.
- ESI ingestion integration.
- Running `ai_logic_adherence` in CI when dbt models change, before they reach production.
- AI-suggested deterministic rules from data profiles, for human approval (e.g. a column never NULL in history but with no `not_null` rule).
- Pooling AI checks from many pipelines into a scheduled batch inference job, if call volume grows.
- An API layer in front of the store for non-Python callers.
- Alerting on failures and DQ results.
- Live per-model dbt logging through dbt-core's programmatic invocation callbacks.
- Reprocessing workflow for bad records.
