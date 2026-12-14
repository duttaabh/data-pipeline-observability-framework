-- Observability tables written by obs_sdk. Applied by `scripts/warehouse.py setup`.
-- All timestamps are UTC. Primary keys are informational: Redshift doesn't enforce them,
-- so the SDK and loaders guarantee uniqueness.

create schema if not exists obs;

-- Business names for pipelines (DAGs) and their steps (tasks). One row per step; the
-- pipeline's attributes are repeated on each row. Loaded from config/inventory/*.yml.
create table if not exists obs.job_inventory (
    pipeline_id             varchar(250)   not null,
    step_id                 varchar(250)   not null,
    pipeline_business_name  varchar(500)   not null,
    pipeline_description    varchar(4000),
    owner                   varchar(250),
    domain                  varchar(250),
    schedule                varchar(250),
    sla_minutes             integer,
    criticality             varchar(20),
    pipeline_active         boolean        not null,
    step_business_name      varchar(500)   not null,
    step_description        varchar(4000),
    step_order              integer        not null,
    step_type               varchar(50)    not null,
    target_table            varchar(500),
    business_definition     varchar(65535),
    step_active             boolean        not null,
    loaded_at               timestamp      not null,
    primary key (pipeline_id, step_id)
);

-- Insert-only run events. Step events have step_id and attempt; pipeline events don't.
create table if not exists obs.run_events (
    event_id          varchar(36)    not null,
    pipeline_run_id   varchar(500)   not null,
    pipeline_id       varchar(250)   not null,
    run_id            varchar(250)   not null,
    step_id           varchar(250),
    attempt           integer,
    parent_step_id    varchar(250),
    event_type        varchar(20)    not null,
    event_ts          timestamp      not null,
    logical_date      timestamp,
    records_read      bigint,
    records_inserted  bigint,
    records_updated   bigint,
    records_rejected  bigint,
    error_message     varchar(4000),
    details           super,
    primary key (event_id)
);

-- Links to each step attempt's logs (Airflow UI, CloudWatch, dbt logs in S3, ...).
create table if not exists obs.run_logs (
    pipeline_run_id   varchar(500)   not null,
    pipeline_id       varchar(250)   not null,
    step_id           varchar(250)   not null,
    attempt           integer        not null,
    log_type          varchar(50)    not null,
    url               varchar(4000)  not null,
    created_at        timestamp      not null
);
