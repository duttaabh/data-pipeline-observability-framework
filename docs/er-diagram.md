# Data model (Redshift)

All tables live in the Redshift Serverless database `analytics`. Redshift doesn't enforce primary or foreign keys, so the relationships below are logical: the SDK and loaders keep them consistent, and the views join on them.

| Object | Kind | Status | Defined in |
|---|---|---|---|
| `obs.job_inventory` | table | Built (Phase 2) | `sql/ddl/010_obs_tables.sql` |
| `obs.run_events` | table | Built (Phase 2) | `sql/ddl/010_obs_tables.sql` |
| `obs.run_logs` | table | Built (Phase 2) | `sql/ddl/010_obs_tables.sql` |
| `obs.pipelines` | view | Built (Phase 2) | `sql/views/020_obs_views.sql` |
| `obs.run_stats` | view | Built (Phase 2) | `sql/views/020_obs_views.sql` |
| `obs.pipeline_run_stats` | view | Built (Phase 2) | `sql/views/020_obs_views.sql` |
| `obs.dq_rules` | table | Built (Phase 4) | `sql/ddl/030_dq_tables.sql` |
| `obs.dq_stats` | table | Built (Phase 4; AI columns filled in Phase 5) | `sql/ddl/030_dq_tables.sql` |
| `obs.dq_logs` | table | Built (Phase 4) | `sql/ddl/030_dq_tables.sql` |
| `dq.bad_records` | table | Built (Phase 4) | `sql/ddl/030_dq_tables.sql` |
| `obs.run_triage` | table | Built (Phase 5) | `sql/ddl/040_ai_tables.sql` |
| `staging`, `silver`, `gold` tables | tables | Built (Phase 3; `silver.customers` and `staging.orders_checked` in Phase 4) | `dags/orders_lib/sql/tables.sql`, created by the pipeline |
| `gold_audit.daily_sales` | table | Built (Phase 3) | dbt model `dags/dbt/orders_dbt/models/gold/daily_sales.sql` |

The AI columns of `obs.dq_stats` are filled in for AI rules only (Phase 5).

## Observability schema

```mermaid
erDiagram
    JOB_INVENTORY["obs.job_inventory"] {
        varchar pipeline_id PK "Airflow dag_id"
        varchar step_id PK "Airflow task_id"
        varchar pipeline_business_name
        varchar pipeline_description
        varchar owner
        varchar domain
        varchar schedule
        integer sla_minutes
        varchar criticality "low, medium, high, critical"
        boolean pipeline_active
        varchar step_business_name
        varchar step_description
        integer step_order
        varchar step_type "python, sql, bash, dbt, dbt_model, ai, sensor, other"
        varchar target_table
        varchar business_definition "used by the AI validator"
        boolean step_active
        timestamp loaded_at
    }

    RUN_EVENTS["obs.run_events"] {
        varchar event_id PK "UUID"
        varchar pipeline_run_id "dag_id/run_id"
        varchar pipeline_id FK
        varchar run_id
        varchar step_id FK "null for pipeline-level events"
        integer attempt "Airflow try_number"
        varchar parent_step_id "dbt models: the dbt step"
        varchar event_type "STARTED, METRICS, SUCCESS, FAILED, UP_FOR_RETRY, SKIPPED"
        timestamp event_ts
        timestamp logical_date
        bigint records_read
        bigint records_inserted
        bigint records_updated
        bigint records_rejected
        varchar error_message
        super details
    }

    RUN_LOGS["obs.run_logs"] {
        varchar pipeline_run_id
        varchar pipeline_id FK
        varchar step_id FK
        integer attempt
        varchar log_type "airflow_ui, cloudwatch, dbt_log, dbt_artifacts"
        varchar url
        timestamp created_at
    }

    DQ_RULES["obs.dq_rules"] {
        varchar rule_id PK
        varchar pipeline_id FK
        varchar step_id FK
        varchar table_name
        varchar rule_name
        varchar description
        varchar category "deterministic, ai"
        varchar rule_type "not_null, aggregate_reconciliation, ..."
        varchar scope "row, batch"
        super rule_columns
        super params
        varchar severity "error, warn"
        varchar action "quarantine, keep, fail, warn"
        boolean enabled
        varchar version "hash of the definition"
        varchar owner
        timestamp loaded_at
    }
    DQ_STATS["obs.dq_stats"] {
        varchar dq_result_id PK
        varchar pipeline_run_id
        varchar pipeline_id FK
        varchar run_id
        varchar step_id FK
        integer attempt
        varchar rule_id FK
        varchar rule_version
        varchar rule_type
        varchar category
        varchar severity
        varchar table_name
        varchar status "PASS, WARN, FAIL, ERROR"
        varchar message
        varchar observed_value
        varchar expected_value
        bigint rows_checked
        bigint rows_failed
        bigint rows_quarantined
        varchar ai_verdict "Phase 5"
        double ai_confidence "Phase 5"
        varchar ai_summary "Phase 5"
        super ai_findings "Phase 5"
        varchar model_id "Phase 5"
        varchar prompt_version "Phase 5"
        varchar input_hash "Phase 5"
        boolean cached "Phase 5"
        super details
        timestamp evaluated_at
    }
    DQ_LOGS["obs.dq_logs"] {
        varchar dq_result_id FK
        varchar log_type "airflow_ui, cloudwatch, redshift_query, ai_transcript"
        varchar url
        varchar reference "e.g. Data API statement ID"
        varchar content "e.g. the SQL text"
        timestamp created_at
    }
    BAD_RECORDS["dq.bad_records"] {
        varchar bad_record_id PK
        varchar pipeline_run_id
        varchar pipeline_id FK
        varchar step_id FK
        integer attempt
        varchar source_table
        varchar target_table
        varchar record_key
        super record "the original row as JSON"
        super failed_rule_ids "JSON array"
        varchar status "new, reprocessed, ignored"
        timestamp quarantined_at
    }
    RUN_TRIAGE["obs.run_triage"] {
        varchar triage_id PK
        varchar pipeline_run_id
        varchar pipeline_id FK
        varchar run_id
        varchar step_id "the triage task"
        integer attempt
        varchar run_outcome "FAILED, SUCCEEDED_WITH_WARNINGS"
        varchar status "DONE, ERROR"
        varchar category "source_data, schema_change, ..."
        varchar likely_cause
        varchar summary
        super evidence "fact keys the model relied on"
        super suggested_actions
        varchar model_id
        varchar prompt_version
        varchar transcript_uri
        varchar error_message
        timestamp created_at
    }
    JOB_INVENTORY |o--o{ RUN_EVENTS : "names the step of"
    JOB_INVENTORY |o--o{ RUN_LOGS : "names the step of"
    JOB_INVENTORY ||--o{ DQ_RULES : "has rules for its steps"
    DQ_RULES ||--o{ DQ_STATS : "is evaluated as"
    DQ_STATS ||--o{ DQ_LOGS : "links to logs in"
    JOB_INVENTORY |o--o{ BAD_RECORDS : "quarantined by step"
    JOB_INVENTORY |o--o{ RUN_TRIAGE : "explains runs of"
```

How the keys connect:

- **Pipeline and step.** `pipeline_id` is the Airflow `dag_id` and `step_id` is the `task_id` (`group.task` inside task groups). Every other table points at `obs.job_inventory` through this pair. The link is "zero or one" because a task that isn't in the inventory is still logged; the views mark it `registered = false`.
- **Run and attempt.** `pipeline_run_id` (`<dag_id>/<run_id>`) identifies one pipeline run, and `attempt` (Airflow's `try_number`) one try of a step in it. `run_events`, `run_logs`, `dq_stats`, `bad_records` and `run_triage` all carry it, so a step attempt's events, log links, rule results and bad rows can be joined directly.
- **Insert-only events.** A step attempt has several rows in `run_events` (STARTED, METRICS, then one terminal event). The `obs.run_stats` view collapses them into one row.

## Views

```mermaid
flowchart LR
    JI[("obs.job_inventory")] --> P["obs.pipelines<br/>one row per pipeline"]
    RE[("obs.run_events")] --> RS["obs.run_stats<br/>one row per step attempt"]
    RL[("obs.run_logs")] --> RS
    JI --> RS
    P --> RS
    RE --> PRS["obs.pipeline_run_stats<br/>one row per pipeline run"]
    RS --> PRS
    P --> PRS
```

| View | Grain | Main columns |
|---|---|---|
| `obs.pipelines` | Pipeline | Business name, description, owner, domain, schedule, SLA, criticality, active flag, step count |
| `obs.run_stats` | Step attempt | Business names, step order and type, status (last terminal event, or RUNNING), start, end, duration, record counts, error, Airflow UI and CloudWatch log links, registered flag |
| `obs.pipeline_run_stats` | Pipeline run | Business name, status (DAG success or failure callback, or RUNNING), start (first step start), end, duration, SLA and whether it was breached, steps expected and run, retried and failed attempts, error |

Dashboard views (`sql/views/030_dashboard_views.sql`), the only obs objects the QuickSight database user (role `obs_reader`) can read. It can also read `obs_reader_meta.svv_table_info`, an empty stand-in for the system view QuickSight probes for row counts (`sql/ddl/050_dashboard_reader.sql`):

| View | Grain | Main columns |
|---|---|---|
| `obs.run_info` | Pipeline run | Business date (`run_date`) and parameters, from the STARTED events (not granted to QuickSight) |
| `obs.dash_pipeline_days` | Pipeline and date key | The dashboard's first level: for date key `Latest` each pipeline's latest run, for each date its latest run that day, with health (NEVER_RUN or NO_RUN when there's no run), status, data quality, bad records, triage and the number of runs that day |
| `obs.dash_pipeline_choices` | Picker value | `All`, then every pipeline, for the dashboard's Pipeline picker |
| `obs.dash_pipeline_status` | Pipeline | Not on the dashboard; for SQL. Health (NEVER_RUN, FAILED, SUCCEEDED_WITH_WARNINGS, NO_RECENT_RUN, HEALTHY), last run, its data quality and triage summary, Airflow run link, runs, failures and SLA breaches in the last 7 days. Includes inventory pipelines that never ran and runs of pipelines missing from the inventory |
| `obs.dash_runs` | Pipeline run | `pipeline_run_stats` plus business date, parameters, rule counts by status, overall data quality status, bad records (latest attempt), triage, Airflow run link, and the drill-down keys `run_date_key`, `run_key`, `is_latest_run`, `is_latest_for_date`. The views below carry the same keys |
| `obs.dash_step_attempts` | Step attempt | `run_stats` plus the run's business date and status, rules failed and warned by the attempt, and what needs attention (`attention`, `attention_order`, `issue`) |
| `obs.dash_attention` | Pipeline, date key and step | The dashboard's "What needs attention" table: for each pipeline that isn't healthy, the steps of its run that failed, retried or had rules fail or warn, or one row without a step (no run, or a problem of the whole run) |
| `obs.dash_step_choices` | Picker value | For each Pipeline picker value, `All` and that pipeline's steps in order, for the Step picker |
| `obs.dash_dq_results` | Rule evaluation | Rule name and description, business names, status, counts, AI verdict and summary, number of findings, `is_latest` per run and rule, links to the Airflow and CloudWatch logs and the AI transcript, Redshift statement ID |
| `obs.dash_triage` | Triage | Run outcome, category, likely cause, summary, suggested actions, S3 console link to the transcript |
| `obs.dash_bad_records` | Quarantined row | The row as JSON, the failed rule IDs, business names and the run's business date |

## Sample pipeline data

```mermaid
erDiagram
    STAGING_ORDERS["staging.orders"] {
        varchar order_id "all columns varchar"
        varchar customer_id
        varchar order_ts
        varchar amount
        varchar currency
        varchar status
        varchar country
        varchar channel
    }
    CUSTOMERS["silver.customers"] {
        varchar customer_id PK
        varchar country
        date signup_date
    }
    SILVER_ORDERS["silver.orders"] {
        varchar order_id PK
        varchar customer_id FK
        timestamp order_ts
        date order_date "store-local date"
        decimal amount
        varchar currency
        varchar status "placed, shipped, cancelled, ..."
        varchar country
        varchar channel
        varchar pipeline_run_id "run that last wrote the row"
    }
    DAILY_SALES_AUDIT["gold_audit.daily_sales"] {
        date order_date PK
        varchar country PK
        bigint order_count
        decimal revenue "excludes cancelled orders"
        decimal avg_order_value
    }
    DAILY_SALES["gold.daily_sales"] {
        date order_date PK
        varchar country PK
        bigint order_count
        decimal revenue
        decimal avg_order_value
        timestamp published_at
    }

    STAGING_ORDERS ||--o| SILVER_ORDERS : "cleansed and merged into"
    CUSTOMERS ||--o{ SILVER_ORDERS : "places"
    SILVER_ORDERS }o--|| DAILY_SALES_AUDIT : "aggregated by dbt into"
    DAILY_SALES_AUDIT ||--|| DAILY_SALES : "published to"
```

- `staging.orders` holds one run's raw rows as text, so bad values can't break the COPY. The row rules copy it to `staging.orders_checked` with the rules each row failed; rows that failed a quarantine rule go to `dq.bad_records` instead of `silver.orders`.
- `silver.customers` (1 million customers) and `silver.countries` are reference data, reloaded at the start of each `cleanse_conform` for the `referential_integrity` rules.
- `silver.orders` grows by one day per run, about 10 million rows.
- `gold_audit.daily_sales` is what dbt builds and the rules check. `publish` copies the run date's rows to `gold.daily_sales` only if no blocking rule failed in `aggregate.validate`. Consumers read only `gold`.

### Customer pipelines

```mermaid
erDiagram
    CUSTOMER_CHANGES["silver.customer_changes"] {
        date business_date PK
        varchar customer_id PK
        varchar change_type "new or update"
        varchar segment
        varchar loyalty_tier
        char attributes_hash "md5 of the tracked attributes"
    }
    DIM_CUSTOMER["gold.dim_customer"] {
        varchar customer_sk PK "customer_id@yyyymmdd"
        varchar customer_id
        varchar segment
        varchar loyalty_tier
        date valid_from "inclusive"
        date valid_to "exclusive; 9999-12-31 when current"
        boolean is_current
        varchar change_type "snapshot, new or update"
    }
    DIM_LOADS["gold.dim_customer_loads"] {
        date business_date PK
        bigint new_versions
        varchar pipeline_run_id
    }
    FCT["gold.fct_customer_orders"] {
        varchar order_id PK
        date order_date
        varchar customer_sk FK "version valid on order_date"
        varchar customer_segment
        decimal amount
    }
    SILVER_ORDERS["silver.orders"] {
        varchar order_id PK
        varchar customer_id
    }
    CUSTOMER_CHANGES }o--|| DIM_CUSTOMER : "applied as versions to"
    DIM_CUSTOMER ||--o{ DIM_LOADS : "dates applied"
    DIM_CUSTOMER ||--o{ FCT : "version of"
    SILVER_ORDERS ||--|| FCT : "one row per order"
```

- `customer_dimension` stages the CRM's change file in `staging.customer_changes` (all text), keeps the clean rows in `silver.customer_changes` (about 12,000 a day: 2,000 signups and 10,000 profile changes), and builds the next state of the dimension in `gold_audit.dim_customer`, which `publish` copies to `gold.dim_customer`. The first run starts from the CRM snapshot (`staging.customer_snapshot`, 1 million customers): one version per customer, valid from the signup date.
- A change whose tracked attributes (name, email, segment, loyalty tier, country) differ from the current version's ends that version on the business date and starts a new one; an identical change makes no version.
- `customer_orders` builds `gold_audit.fct_customer_orders` with dbt (one table holding the run's date, about 10 million rows) by joining `silver.orders` to the version with `valid_from <= order_date < valid_to`, and `publish` replaces the date in `gold.fct_customer_orders`.

