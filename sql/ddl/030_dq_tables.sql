-- Data quality: rule definitions, results, result log links, and quarantined rows.
-- Rules are loaded from config/dq_rules/*.yml by `scripts/warehouse.py load-rules`.

create schema if not exists dq;

create table if not exists obs.dq_rules (
    rule_id      varchar(100)   not null,
    pipeline_id  varchar(250)   not null,
    step_id      varchar(250)   not null,
    table_name   varchar(500)   not null,
    rule_name    varchar(500)   not null,
    description  varchar(4000),
    category     varchar(20)    not null,   -- deterministic, ai
    rule_type    varchar(50)    not null,
    scope        varchar(10)    not null,   -- row, batch
    rule_columns super,
    params       super,
    severity     varchar(10)    not null,   -- error, warn
    action       varchar(20)    not null,   -- quarantine, keep, fail
    enabled      boolean        not null,
    version      varchar(20)    not null,   -- hash of the rule's definition
    owner        varchar(250),
    loaded_at    timestamp      not null,
    primary key (rule_id)
);

-- One row per rule evaluation.
create table if not exists obs.dq_stats (
    dq_result_id      varchar(36)     not null,
    pipeline_run_id   varchar(500)    not null,
    pipeline_id       varchar(250)    not null,
    run_id            varchar(250)    not null,
    step_id           varchar(250)    not null,
    attempt           integer         not null,
    rule_id           varchar(100)    not null,
    rule_version      varchar(20)     not null,
    rule_type         varchar(50)     not null,
    category          varchar(20)     not null,
    severity          varchar(10)     not null,
    table_name        varchar(500)    not null,
    status            varchar(10)     not null,   -- PASS, WARN, FAIL, ERROR
    message           varchar(4000),
    observed_value    varchar(500),
    expected_value    varchar(500),
    rows_checked      bigint,
    rows_failed       bigint,
    rows_quarantined  bigint,
    -- AI rules (Phase 5)
    ai_verdict        varchar(10),
    ai_confidence     double precision,
    ai_summary        varchar(4000),
    ai_findings       super,
    model_id          varchar(200),
    prompt_version    varchar(50),
    input_hash        varchar(64),
    cached            boolean,
    details           super,
    evaluated_at      timestamp       not null,
    primary key (dq_result_id)
);

-- Links and references for each result: the task's logs, the Redshift statement, AI transcripts.
create table if not exists obs.dq_logs (
    dq_result_id  varchar(36)     not null,
    log_type      varchar(50)     not null,   -- airflow_ui, cloudwatch, redshift_query, ai_transcript
    url           varchar(4000),
    reference     varchar(500),               -- e.g. the Data API statement ID
    content       varchar(65535),             -- e.g. the SQL text
    created_at    timestamp       not null
);

-- Rows that failed row-level rules and were not loaded. One table for all pipelines.
create table if not exists dq.bad_records (
    bad_record_id    varchar(36)    not null,
    pipeline_run_id  varchar(500)   not null,
    pipeline_id      varchar(250)   not null,
    step_id          varchar(250)   not null,
    attempt          integer        not null,
    source_table     varchar(500)   not null,
    target_table     varchar(500),
    record_key       varchar(500),
    record           super          not null,   -- the original row as JSON
    failed_rule_ids  super          not null,   -- JSON array of rule IDs
    status           varchar(20)    not null,   -- new, reprocessed, ignored
    quarantined_at   timestamp      not null,
    primary key (bad_record_id)
);
