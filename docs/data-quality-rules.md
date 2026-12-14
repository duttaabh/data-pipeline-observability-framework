# Data quality rules

This is the specification for the data quality rules. The deterministic rules (Phase 4) and the AI rules (Phase 5) are built and verified on AWS; see [poc-plan.md](poc-plan.md). AI rules are described in detail in [ai-validation.md](ai-validation.md).

## How rules work

```mermaid
flowchart LR
    Y["config/dq_rules/*.yml"] -->|"scripts/warehouse.py load-rules"| R[("obs.dq_rules")]
    R --> E["obs_sdk data quality engine<br/>(in the pipeline step)"]
    E -->|"SQL through the Data API"| RS[("Redshift tables")]
    E -->|"aggregates"| B["Amazon Bedrock<br/>(AI rules only)"]
    E --> S[("obs.dq_stats<br/>one row per rule evaluation")]
    E --> L[("obs.dq_logs<br/>query IDs, log links, AI transcripts")]
    E --> Q[("dq.bad_records<br/>quarantined rows")]
```

- **Rules are data, not code.** Each pipeline has a YAML file in `config/dq_rules/`, reviewed in Git like any change and loaded into `obs.dq_rules`. Changing a rule doesn't need a DAG change or a redeploy.
- **Rules run inside the pipeline step** that owns them (`step` in the rule), through the SDK. Deterministic rules become SQL that runs in Redshift, so no data passes through the MWAA worker, even at 10 million rows per run.
- **Every evaluation is recorded** in `obs.dq_stats` with its numbers, and linked in `obs.dq_logs` to the Redshift query, the task's logs and, for AI rules, the model transcript.

## Rule fields

| Field | Required | Meaning |
|---|---|---|
| `id` | yes | Unique across all pipelines, e.g. `orders_amount_range` |
| `step` | yes | The task that runs the rule, e.g. `cleanse_conform` or `aggregate.validate` |
| `table` | yes | The table the rule checks |
| `type` | yes | One of the rule types below |
| `name` | yes | Plain-language name shown in the Data Quality Report |
| `description` | no | Why the rule exists |
| `columns` | depends on type | Columns the rule checks |
| `params` | depends on type | Type-specific settings, listed per type below |
| `severity` | batch and AI rules | `error` or `warn`. Default `error` for deterministic batch rules, `warn` for AI rules |
| `action` | row rules | `quarantine` (default) or `keep` |
| `enabled` | no | Default `true` |
| `owner` | no | Team or person to contact |

The loader validates every file before loading (unknown fields, unknown types, missing params, steps that aren't in the job inventory) and records a version for each rule: a hash of its definition. Each result in `obs.dq_stats` stores the version it was evaluated with.

## What happens when a rule fails

Each evaluation gets one status:

| Status | Meaning |
|---|---|
| `PASS` | Nothing failed |
| `WARN` | Something failed but the rule doesn't stop the step: a `warn` rule failed, or a row rule quarantined or kept failing rows |
| `FAIL` | An `error` rule failed |
| `ERROR` | The rule couldn't be evaluated (a SQL error, a timeout, a Bedrock error, invalid model output) |

**Row rules** check individual rows of the staging table in `cleanse_conform`:
- With `action: quarantine`, failing rows go to `dq.bad_records` and are not loaded into silver. With `action: keep`, they are loaded and only counted.
- Either way the rule reports `WARN` with the number of rows, and doesn't fail the step on its own. To stop a batch with too many bad rows, use `bad_record_ratio`.
- Used on any other table (for example `gold_audit.daily_sales`), rows can't be quarantined, so a row rule type becomes a batch check: it counts failing rows and fails if there are more than `params.max_failing_rows` (default 0).

**Batch rules** check a table or a whole run. A failing `error` rule fails the step with `AirflowFailException`, so Airflow doesn't retry a run whose data won't change, later steps don't run, and `publish` never copies the data to gold.

**Rules that can't be evaluated:**
- **Deterministic rules fail closed.** An `ERROR` on an `error`-severity deterministic rule fails the step, because an unchecked batch shouldn't reach consumers.
- **AI rules fail open.** An `ERROR` on an AI rule is recorded and the step continues (see [ai-validation.md](ai-validation.md)).

## Order of evaluation

`cleanse_conform`:
1. `schema_validation` on every part file's header. Stop if it fails; nothing is loaded.
2. Reload the reference tables the rules use (`silver.countries`, `silver.customers`), then COPY the files into `staging.orders`, all columns as text.
3. One SQL pass over staging evaluates every row rule (`type_check`, `not_null`, `accepted_values`, `value_range`, `regex`, `referential_integrity`, row-level `custom_sql`) and `duplicate_key`. Each row gets the list of rules it failed.
   The pass writes `staging.orders_checked`: the staged rows plus `failed_rules` (quarantine rules) and `flagged_rules` (keep rules). On 10 million rows it takes about 12 seconds at 8 RPUs.
4. `bad_record_ratio`. Stop if it fails; the bad rows are still written to `dq.bad_records` for investigation.
5. In one transaction, MERGE the good rows into `silver.orders` and insert the bad rows into `dq.bad_records`.
6. `source_to_target_count`.

The results are recorded in `obs.dq_stats` and `obs.dq_logs` whether the step passes, stops early or fails. A rule whose type the step can't evaluate (for example `aggregate_reconciliation` with `step: cleanse_conform`) is recorded as `ERROR` and stops the step.

`aggregate.validate` (after `dbt_build`): every deterministic rule of the step, on `gold_audit.daily_sales`, including `aggregate_reconciliation`. A blocking result fails the task, so `publish` doesn't run.

`ai_validate`: AI rules (see [ai-validation.md](ai-validation.md)).

## Deterministic rules

### schema_validation
- **Checks:** every source part file's header matches the contract (column names, count and order). Only the first bytes of each gzip file are read.
- **Scope:** batch. **Default severity:** error.
- **Params:** `contract`, a list of `{name, type, nullable}` (the types also drive `type_check`); `allow_extra_columns` (default `false`).
- **Records:** expected vs actual header, and the first file that differs.
- **Catches:** a renamed, reordered, added or missing source column (scenario 4).

### type_check
- **Checks:** each value can be converted to the column's contract type: `integer`, `decimal(p,s)`, `date`, `timestamp`, `boolean`, `varchar(n)`. Values are checked with a pattern per type (and a length limit for `varchar`) before any conversion, so a bad value can't make the load fail.
- **Scope:** row. **Action:** always quarantine, because a value that can't be converted can't be loaded.
- **Params:** none; the types come from the `schema_validation` contract. `columns` limits which columns are checked.
- **Catches:** `"12,50"` in a decimal column, `"2026-13-01"` in a date column.

### not_null
- **Checks:** NULL values in NOT NULL columns. Empty strings count as NULL unless `params.empty_is_null` is `false`.
- **Scope:** row. **Default action:** quarantine.
- **Params:** `columns` (required), `empty_is_null` (default `true`).

### referential_integrity
- **Checks:** the value exists in a reference table, e.g. every `customer_id` is in `silver.customers`.
- **Scope:** row. **Default action:** quarantine.
- **Params:** `column`, `reference_table`, `reference_column`. NULLs are left to `not_null`.

### duplicate_key
- **Checks:** more than one row in the batch with the same key. One copy is kept and the others are quarantined.
- **Scope:** row. **Default action:** quarantine (the extra copies).
- **Params:** `columns` (the key), `keep` (`latest` or `earliest`), `order_by` (the column that decides which copy is kept).
- A key that already exists in silver from an earlier run isn't a duplicate: the MERGE updates it and counts it in `records_updated`.

### accepted_values
- **Checks:** the value is in a fixed list.
- **Scope:** row. **Default action:** quarantine.
- **Params:** `column`, `values`, `case_sensitive` (default `true`).
- **Example:** `status` in `placed, shipped, delivered, cancelled, returned`.

### value_range
- **Checks:** the value is between a minimum and a maximum.
- **Scope:** row. **Default action:** quarantine.
- **Params:** `column`, `min`, `max` (either can be omitted), `inclusive` (default `true`).
- **Example:** `amount` between 0 and 1,000,000 (local currency). A unit change (cents instead of dollars) can stay inside the range; `ai_distribution_drift` covers that case.

### regex
- **Checks:** the value matches a POSIX regular expression.
- **Scope:** row. **Default action:** quarantine.
- **Params:** `column`, `pattern`. The loader rejects a pattern that doesn't compile.
- **Example:** `currency` matches `^[A-Z]{3}$`.
- Redshift accepts a regex pattern only as a literal, not as a query parameter, so the pattern is written into the SQL as an escaped string literal (quotes and backslashes doubled). Write the pattern as you would in Python, e.g. `^\d{3}$`.

### source_to_target_count
- **Checks:** no rows were lost in `cleanse_conform`: staging rows = rows inserted into silver + rows updated + rows quarantined (extra duplicate copies are quarantined too). The loaded rows are counted in silver after the MERGE (rows carrying the run's ID) and the quarantined rows in `dq.bad_records`, so the check doesn't just add up numbers derived from each other.
- **Scope:** batch. **Default severity:** error.
- **Params:** `tolerance_rows` (default 0).
- **Records:** staged, inserted, updated and quarantined counts, and the difference.

### bad_record_ratio
- **Checks:** the share of quarantined rows stays at or below a limit. A high share usually means an upstream problem, not a few bad rows.
- **Scope:** batch. **Default severity:** error.
- **Params:** `max_pct` (e.g. `5`).
- **Catches:** scenario 3. Silver is left untouched, and the bad rows are kept for investigation.

### aggregate_reconciliation
- **Checks:** gold totals match the same totals computed independently from silver, per group and overall.
- **Scope:** batch. **Default severity:** error.
- **Params:** `source_table`, `source_filter` and `target_filter` (SQL conditions), `group_by`, `measures` (pairs of `target` column and `source` SQL expression), `tolerance_pct` (default 0). Filters can use the run's values as parameters, e.g. `order_date = cast(:order_date as date)`, so only the run's date is compared.
- **Records:** totals on both sides, and the groups that differ most.
- **Catches:** a dbt model that includes cancelled orders (scenario 6). It doesn't catch logic that moves revenue between groups while keeping the right total; `ai_logic_adherence` looks for that.

### custom_sql
For checks the other types don't cover. Two forms:
- **Row:** `params.row_condition`, a SQL condition that is true for bad rows. Behaves like any row rule.
- **Batch:** `params.failing_rows_sql`, a query that returns one number, the count of failing rows. The rule fails if it's above `params.max_failing_rows` (default 0).

The SQL in `custom_sql`, `source_filter` and `measures` runs in Redshift as written. It comes from the reviewed YAML files, never from pipeline data, and is reviewed like code.

## AI rules

AI rules check the whole dataset, never individual rows, and use aggregates computed in Redshift. Details, inputs and safeguards are in [ai-validation.md](ai-validation.md). They run in the `ai_validate` step, default to severity `warn`, and fail open: if a check can't be completed, it records `ERROR` and the step continues.

| Type | Checks | Params |
|---|---|---|
| `ai_logic_adherence` | The SQL dbt ran matches the business definition in the job inventory | `dbt_model` (the model name), `definition_step` (the inventory step whose `business_definition` applies, e.g. `dbt.daily_sales`), `input_tables` |
| `ai_integrity_review` | Every difference in rows and amounts between layers is accounted for | `layers`: a list of `{name, table, filter, measures, after_quarantine}`, in pipeline order. Measures with the same name are compared between consecutive layers; use `rows` and `amount` for the ones the quarantine explains, and set `after_quarantine: true` on the first layer after the quarantine. `quarantine`: `amount_field` (the amount key in the quarantined row), `breakdown` (source columns to break quarantined rows down by), `breakdown_table` (the table that has every staged row, for the quarantine rate of each value) |
| `ai_variance` | Today's metrics against recent runs, considering weekdays and calendar events | `date_column`, `metrics` (name → SQL aggregate, over the rule's table), `history_table` (where the history is read, default the rule's table), `history_runs` (default 7), `group_by` and `group_metrics` (per-group metrics, e.g. per country), `holidays` (date → name) |
| `ai_distribution_drift` | Value shares and numeric distributions against the previous runs | `date_column`, `categorical`, `numeric`, `numeric_by` (a column to split numeric percentiles by), `history_runs` (default 7), `top_n` (values per categorical column, default 10) |

Filters and measures can use the run's values as parameters (`:order_date`, `:pipeline_run_id`). Like `custom_sql`, they are SQL from the reviewed YAML files.

`ai_failure_triage` isn't a rule. The `ai_triage` step runs it at the end of every run where a step failed or a rule didn't pass, and writes a plain-language summary of the likely cause to `obs.run_triage`.

## Results

Each evaluation writes one row to `obs.dq_stats` (see [er-diagram.md](er-diagram.md)):
- the rule, version, step, attempt and table, and the status,
- `rows_checked`, `rows_failed`, `rows_quarantined`,
- `observed_value` and `expected_value` (for example the bad-row share and the limit),
- `details`: type-specific numbers, plus up to 10 example keys of failing rows.

`obs.dq_logs` links each result to:
- the Redshift query (query ID and SQL text),
- the task attempt's logs in the Airflow UI and CloudWatch,
- for AI rules, the model transcript in S3.

Each row in `dq.bad_records` holds the original row as JSON (`record`), the IDs of every quarantine rule it failed (`failed_rule_ids`, a JSON array), and a status (`new`, `reprocessed`, `ignored`) for later handling. The rule results in `obs.dq_stats` for the same run and step explain each rule.

## Example: rules for the sample orders pipeline

```yaml
# config/dq_rules/orders_pipeline.yml
pipeline: orders_pipeline

rules:
  - id: orders_schema
    step: cleanse_conform
    table: staging.orders
    type: schema_validation
    name: Source file columns match the contract
    params:
      contract:
        - {name: order_id,    type: varchar(36),    nullable: false}
        - {name: customer_id, type: varchar(20),    nullable: false}
        - {name: order_ts,    type: timestamp,      nullable: false}
        - {name: amount,      type: "decimal(14,2)", nullable: false}
        - {name: currency,    type: varchar(3),     nullable: false}
        - {name: status,      type: varchar(20),    nullable: false}
        - {name: country,     type: varchar(2),     nullable: false}
        - {name: channel,     type: varchar(20),    nullable: true}

  - id: orders_types
    step: cleanse_conform
    table: staging.orders
    type: type_check
    name: Values have the contract's data types

  - id: orders_required_fields
    step: cleanse_conform
    table: staging.orders
    type: not_null
    name: Required fields are present
    columns: [order_id, customer_id, order_ts, amount, currency, status, country]

  - id: orders_known_customer
    step: cleanse_conform
    table: staging.orders
    type: referential_integrity
    name: Order belongs to a known customer
    params: {column: customer_id, reference_table: silver.customers, reference_column: customer_id}

  - id: orders_unique_id
    step: cleanse_conform
    table: staging.orders
    type: duplicate_key
    name: One row per order
    columns: [order_id]
    params: {keep: latest, order_by: order_ts}

  - id: orders_status_values
    step: cleanse_conform
    table: staging.orders
    type: accepted_values
    name: Order status is a known value
    params: {column: status, values: [placed, shipped, delivered, cancelled, returned]}

  - id: orders_amount_range
    step: cleanse_conform
    table: staging.orders
    type: value_range
    name: Order amount is plausible
    params: {column: amount, min: 0, max: 1000000}

  - id: orders_currency_format
    step: cleanse_conform
    table: staging.orders
    type: regex
    name: Currency is a 3-letter code
    params: {column: currency, pattern: "^[A-Z]{3}$"}

  - id: orders_bad_record_ratio
    step: cleanse_conform
    table: staging.orders
    type: bad_record_ratio
    name: At most 5% of rows are bad
    params: {max_pct: 5}

  - id: orders_no_rows_lost
    step: cleanse_conform
    table: silver.orders
    type: source_to_target_count
    name: Every staged row is loaded, merged or quarantined

  - id: daily_sales_reconciles
    step: aggregate.validate
    table: gold_audit.daily_sales
    type: aggregate_reconciliation
    name: Daily revenue matches silver orders
    params:
      source_table: silver.orders
      source_filter: "status <> 'cancelled' and order_date = cast(:order_date as date)"
      target_filter: "order_date = cast(:order_date as date)"
      group_by: [order_date, country]
      measures:
        - {target: revenue,     source: "sum(amount)"}
        - {target: order_count, source: "count(*)"}
      tolerance_pct: 0

  - id: daily_sales_keys_present
    step: aggregate.validate
    table: gold_audit.daily_sales
    type: not_null
    name: Every daily sales row has a date and country
    columns: [order_date, country]

  - id: daily_sales_logic
    step: ai_validate
    table: gold_audit.daily_sales
    type: ai_logic_adherence
    name: Daily revenue logic matches its business definition
    description: Reads the SQL dbt ran and compares it with the business definition. Re-checked only when the SQL, definition, prompt or model changes.
    params: {dbt_model: daily_sales, definition_step: dbt.daily_sales, input_tables: [silver.orders]}
  - id: orders_integrity
    step: ai_validate
    table: gold_audit.daily_sales
    type: ai_integrity_review
    name: Row and amount differences between layers are explained
    description: Staging to silver to gold, with the quarantined rows and the deterministic results of the run.
    params:
      layers:
        - name: staging
          table: staging.orders_checked
          measures:
            rows: count(*)
            order_ids: count(distinct order_id)
            amount: "sum(case when amount ~ '^-?[0-9]{1,30}([.][0-9]{1,8})?$' then cast(amount as decimal(38,8)) end)"
        - name: silver_loaded
          table: silver.orders
          filter: "pipeline_run_id = cast(:pipeline_run_id as varchar(500))"
          after_quarantine: true
          measures: {rows: count(*), order_ids: count(distinct order_id), amount: sum(amount)}
        - name: silver_not_cancelled
          table: silver.orders
          filter: "order_date = cast(:order_date as date) and status <> 'cancelled'"
          measures: {rows: count(*), amount: sum(amount)}
        - name: gold_audit
          table: gold_audit.daily_sales
          filter: "order_date = cast(:order_date as date)"
          measures: {rows: sum(order_count), amount: sum(revenue)}
      quarantine: {amount_field: amount, breakdown: [country, channel], breakdown_table: staging.orders_checked}
  - id: daily_sales_variance
    step: ai_validate
    table: gold_audit.daily_sales
    type: ai_variance
    name: Order volume and revenue are in line with recent days
    description: Today's gold_audit rows against the published days in gold.
    params:
      history_table: gold.daily_sales
      date_column: order_date
      history_runs: 7
      metrics: {order_count: sum(order_count)}
      group_by: country
      group_metrics: {order_count: sum(order_count), revenue: sum(revenue)}
      holidays: {"2026-12-24": Christmas Eve, "2026-12-25": Christmas Day, "2026-12-26": Boxing Day, "2026-12-31": New Year's Eve, "2027-01-01": New Year's Day}
  - id: orders_distribution_drift
    step: ai_validate
    table: silver.orders
    type: ai_distribution_drift
    name: Order values and categories look like recent days
    description: Shares of categorical values and amount percentiles per country, against the previous days in silver.
    params:
      date_column: order_date
      history_runs: 7
      categorical: [currency, status, country, channel]
      numeric: [amount]
      numeric_by: country
```

## Rules for the customer pipelines

`config/dq_rules/customer_dimension.yml` and `config/dq_rules/customer_orders.yml` use the same types:

| Pipeline and step | Rules |
|---|---|
| `customer_dimension` `stage_changes` (on `staging.customer_changes`) | `schema_validation` and `type_check` against the change file's contract; `not_null` on every column; `accepted_values` for change type, segment and loyalty tier; `regex` for the email; `referential_integrity` of the country to `silver.countries`; `duplicate_key` on `customer_id` (one change per customer per day, the latest kept, extras quarantined); `bad_record_ratio` at most 2%; `source_to_target_count` |
| `customer_dimension` `validate` (on `gold_audit.dim_customer`) | `not_null` keys and validity dates; `duplicate_key` on `customer_sk`, and on `customer_id` with `filter: is_current` (one current version per customer); `custom_sql`: versions contiguous (each ends when the next starts), `valid_from < valid_to`, every change of the day in the customer's current version, no customer lost |
| `customer_dimension` `ai_validate` | `ai_variance` on `silver.customer_changes`: signups and profile changes against recent business dates, by segment (`date_run_value: business_date`) |
| `customer_orders` `build.validate` (on `gold_audit.fct_customer_orders`) | `custom_sql`: every order of the date is in the fact; `duplicate_key` on `order_id`; `aggregate_reconciliation` of amount per country and status with `silver.orders`; `not_null` on `customer_sk` and the version's attributes (every order has the customer version of its date); `custom_sql`: the linked version is valid on the order date |
| `customer_orders` `ai_validate` | `ai_logic_adherence` of the dbt model `fct_customer_orders` against its business definition; `ai_variance` of orders and customers per segment against the published days |

