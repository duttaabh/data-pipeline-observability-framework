-- Reporting views over the obs tables. Applied by `scripts/warehouse.py setup`, which drops
-- and recreates them (and then re-applies grants), so column changes are safe.

drop view if exists obs.pipeline_run_stats;
drop view if exists obs.run_stats;
drop view if exists obs.pipelines;

-- One row per pipeline with its business attributes.
create view obs.pipelines as
select
    pipeline_id,
    max(pipeline_business_name) as pipeline_business_name,
    max(pipeline_description)   as pipeline_description,
    max(owner)                  as owner,
    max(domain)                 as domain,
    max(schedule)               as schedule,
    max(sla_minutes)            as sla_minutes,
    max(criticality)            as criticality,
    bool_or(pipeline_active)    as pipeline_active,
    count(*)                    as step_count
from obs.job_inventory
group by pipeline_id;

-- One row per step attempt (and per instance of a mapped task): status, timings, record
-- counts, log links, business names. Status is the attempt's last terminal event, or RUNNING
-- if it has none yet. dbt models appear as steps whose parent_step_id is the dbt task.
create view obs.run_stats as
with step_events as (
    select e.*, coalesce(e.map_index, -1) as map_key
    from obs.run_events e
    where e.step_id is not null
),
attempts as (
    select
        pipeline_run_id,
        pipeline_id,
        run_id,
        step_id,
        attempt,
        map_key,
        max(parent_step_id) as parent_step_id,
        max(logical_date) as logical_date,
        min(case when event_type = 'STARTED' then event_ts end) as start_ts,
        max(case when event_type in ('SUCCESS', 'FAILED', 'UP_FOR_RETRY', 'SKIPPED') then event_ts end) as end_ts,
        sum(records_read)     as records_read,
        sum(records_inserted) as records_inserted,
        sum(records_updated)  as records_updated,
        sum(records_rejected) as records_rejected
    from step_events
    group by pipeline_run_id, pipeline_id, run_id, step_id, attempt, map_key
),
final_events as (
    select
        pipeline_run_id,
        step_id,
        attempt,
        map_key,
        event_type as status,
        error_message,
        row_number() over (
            partition by pipeline_run_id, step_id, attempt, map_key
            order by event_ts desc, event_id
        ) as rn
    from step_events
    where event_type in ('SUCCESS', 'FAILED', 'UP_FOR_RETRY', 'SKIPPED')
),
links as (
    select
        pipeline_run_id,
        step_id,
        attempt,
        coalesce(map_index, -1) as map_key,
        max(case when log_type = 'airflow_ui' then url end) as airflow_log_url,
        max(case when log_type = 'cloudwatch' then url end) as cloudwatch_log_url,
        max(case when log_type = 'dbt_log' then url end) as dbt_log_url,
        max(case when log_type = 'dbt_artifacts' then url end) as dbt_artifacts_url
    from obs.run_logs
    group by pipeline_run_id, step_id, attempt, coalesce(map_index, -1)
)
select
    a.pipeline_run_id,
    a.pipeline_id,
    coalesce(p.pipeline_business_name, a.pipeline_id) as pipeline_business_name,
    a.run_id,
    a.logical_date,
    a.step_id,
    coalesce(i.step_business_name, a.step_id) as step_business_name,
    i.step_order,
    i.step_type,
    a.parent_step_id,
    a.attempt,
    nullif(a.map_key, -1) as map_index,
    coalesce(f.status, 'RUNNING') as status,
    a.start_ts,
    a.end_ts,
    datediff(millisecond, a.start_ts, a.end_ts) / 1000.0 as duration_seconds,
    a.records_read,
    a.records_inserted,
    a.records_updated,
    a.records_rejected,
    f.error_message,
    l.airflow_log_url,
    l.cloudwatch_log_url,
    l.dbt_log_url,
    l.dbt_artifacts_url,
    i.step_id is not null as registered
from attempts a
left join final_events f
    on f.pipeline_run_id = a.pipeline_run_id
   and f.step_id = a.step_id
   and f.attempt = a.attempt
   and f.map_key = a.map_key
   and f.rn = 1
left join links l
    on l.pipeline_run_id = a.pipeline_run_id
   and l.step_id = a.step_id
   and l.attempt = a.attempt
   and l.map_key = a.map_key
left join obs.job_inventory i
    on i.pipeline_id = a.pipeline_id
   and i.step_id = a.step_id
left join obs.pipelines p
    on p.pipeline_id = a.pipeline_id;

-- One row per pipeline run. The run starts with its first step and ends with the DAG's
-- success or failure callback; until then its status is RUNNING.
create view obs.pipeline_run_stats as
with runs as (
    select
        pipeline_run_id,
        pipeline_id,
        run_id,
        max(logical_date) as logical_date,
        min(case when event_type = 'STARTED' then event_ts end) as start_ts
    from obs.run_events
    group by pipeline_run_id, pipeline_id, run_id
),
final_events as (
    select
        pipeline_run_id,
        event_type as status,
        event_ts as end_ts,
        error_message,
        row_number() over (partition by pipeline_run_id order by event_ts desc, event_id) as rn
    from obs.run_events
    where step_id is null
      and event_type in ('SUCCESS', 'FAILED')
),
steps as (
    select
        pipeline_run_id,
        count(distinct step_id) as steps_run,
        sum(case when status = 'FAILED' then 1 else 0 end) as failed_attempts,
        sum(case when status = 'UP_FOR_RETRY' then 1 else 0 end) as retried_attempts,
        sum(case when status = 'RUNNING' then 1 else 0 end) as running_attempts
    from obs.run_stats
    group by pipeline_run_id
)
select
    r.pipeline_run_id,
    r.pipeline_id,
    coalesce(p.pipeline_business_name, r.pipeline_id) as pipeline_business_name,
    r.run_id,
    r.logical_date,
    coalesce(f.status, 'RUNNING') as status,
    r.start_ts,
    f.end_ts,
    datediff(millisecond, r.start_ts, f.end_ts) / 1000.0 as duration_seconds,
    p.sla_minutes,
    case
        when p.sla_minutes is null or r.start_ts is null or f.end_ts is null then null
        else datediff(second, r.start_ts, f.end_ts) > p.sla_minutes * 60
    end as sla_breached,
    p.step_count as steps_expected,
    coalesce(s.steps_run, 0) as steps_run,
    coalesce(s.failed_attempts, 0) as failed_attempts,
    coalesce(s.retried_attempts, 0) as retried_attempts,
    f.error_message,
    p.pipeline_id is not null as registered
from runs r
left join final_events f
    on f.pipeline_run_id = r.pipeline_run_id
   and f.rn = 1
left join steps s
    on s.pipeline_run_id = r.pipeline_run_id
left join obs.pipelines p
    on p.pipeline_id = r.pipeline_id;
