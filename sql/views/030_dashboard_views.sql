-- Views for the QuickSight dashboards (Pipeline Dashboard and Data Quality Report).
-- The QuickSight database user (role obs_reader) can read only the obs.dash_* views.
-- Business names come from the job inventory; links point to the Airflow UI, CloudWatch and S3.

-- One row per pipeline run: its business date and parameters, from the STARTED events
-- (obs_sdk records them at the start of every task attempt).
create view obs.run_info as
select
    pipeline_run_id,
    cast(max(nullif(json_extract_path_text(json_serialize(details), 'run_date'), '')) as date) as run_date,
    max(nullif(json_extract_path_text(json_serialize(details), 'params'), '')) as run_params
from obs.run_events
where details is not null
group by pipeline_run_id;

-- One row per pipeline run, with its data quality outcome and AI triage.
-- Drill-down keys: run_date_key (YYYY-MM-DD), run_key ("<date>|<pipeline name>|<pipeline_run_id>",
-- what the dashboard's run selection holds), and flags for the latest run per pipeline and per
-- pipeline and date.
create view obs.dash_runs as
with latest_results as (
    select
        pipeline_run_id,
        status,
        category,
        json_array_length(nullif(json_serialize(ai_findings), 'null')) as ai_finding_count,
        row_number() over (partition by pipeline_run_id, rule_id order by evaluated_at desc, dq_result_id) as rn
    from obs.dq_stats
),
dq as (
    select
        pipeline_run_id,
        count(*) as rules_evaluated,
        sum(case when status = 'PASS' then 1 else 0 end) as rules_passed,
        sum(case when status = 'WARN' then 1 else 0 end) as rules_warned,
        sum(case when status = 'FAIL' then 1 else 0 end) as rules_failed,
        sum(case when status = 'ERROR' then 1 else 0 end) as rules_errored,
        -- AI checks: how many ran, how many flagged the data (WARN or FAIL), and their findings.
        sum(case when category = 'ai' then 1 else 0 end) as ai_checks,
        sum(case when category = 'ai' and status in ('WARN', 'FAIL') then 1 else 0 end) as ai_checks_flagged,
        sum(case when category = 'ai' then coalesce(ai_finding_count, 0) else 0 end) as ai_findings
    from latest_results
    where rn = 1
    group by pipeline_run_id
),
bad_attempts as (
    select pipeline_run_id, step_id, max(attempt) as attempt
    from dq.bad_records
    group by pipeline_run_id, step_id
),
bad as (
    select b.pipeline_run_id, count(*) as bad_records
    from dq.bad_records b
    join bad_attempts a on a.pipeline_run_id = b.pipeline_run_id and a.step_id = b.step_id and a.attempt = b.attempt
    group by b.pipeline_run_id
),
triage as (
    select
        pipeline_run_id,
        status,
        category,
        likely_cause,
        summary,
        row_number() over (partition by pipeline_run_id order by created_at desc, triage_id) as rn
    from obs.run_triage
),
run_links as (
    select pipeline_run_id, max(split_part(url, '/tasks/', 1)) as airflow_run_url
    from obs.run_logs
    where log_type = 'airflow_ui'
    group by pipeline_run_id
),
base as (
    select
        r.pipeline_run_id,
        r.pipeline_id,
        r.pipeline_business_name,
        r.run_id,
        coalesce(i.run_date, cast(r.logical_date as date), cast(r.start_ts as date)) as run_date,
        i.run_params,
        r.status,
        r.start_ts,
        r.end_ts,
        r.duration_seconds,
        round(r.duration_seconds / 60.0, 2) as duration_minutes,
        r.sla_minutes,
        case when r.sla_breached then 'Yes' when not r.sla_breached then 'No' end as sla_breached,
        r.steps_expected,
        r.steps_run,
        r.failed_attempts,
        r.retried_attempts,
        r.error_message,
        coalesce(d.rules_evaluated, 0) as rules_evaluated,
        coalesce(d.rules_passed, 0) as rules_passed,
        coalesce(d.rules_warned, 0) as rules_warned,
        coalesce(d.rules_failed, 0) as rules_failed,
        coalesce(d.rules_errored, 0) as rules_errored,
        coalesce(d.ai_checks, 0) as ai_checks,
        coalesce(d.ai_checks_flagged, 0) as ai_checks_flagged,
        coalesce(d.ai_findings, 0) as ai_findings,
        coalesce(b.bad_records, 0) as bad_records,
        case
            when d.rules_evaluated is null then 'NOT_CHECKED'
            when d.rules_failed > 0 then 'FAIL'
            when d.rules_errored > 0 then 'ERROR'
            when d.rules_warned > 0 then 'WARN'
            else 'PASS'
        end as dq_status,
        t.category as triage_category,
        t.likely_cause as triage_likely_cause,
        t.summary as triage_summary,
        l.airflow_run_url,
        case when r.registered then 'Yes' else 'No' end as registered
    from obs.pipeline_run_stats r
    left join obs.run_info i on i.pipeline_run_id = r.pipeline_run_id
    left join dq d on d.pipeline_run_id = r.pipeline_run_id
    left join bad b on b.pipeline_run_id = r.pipeline_run_id
    left join triage t on t.pipeline_run_id = r.pipeline_run_id and t.rn = 1
    left join run_links l on l.pipeline_run_id = r.pipeline_run_id
)
select
    b.*,
    to_char(b.run_date, 'YYYY-MM-DD') as run_date_key,
    to_char(b.run_date, 'YYYY-MM-DD') || '|' || b.pipeline_business_name || '|' || b.pipeline_run_id as run_key,
    case when row_number() over (partition by b.pipeline_id order by b.start_ts desc, b.pipeline_run_id desc) = 1
         then 1 else 0 end as is_latest_run,
    case when row_number() over (partition by b.pipeline_id, b.run_date order by b.start_ts desc, b.pipeline_run_id desc) = 1
         then 1 else 0 end as is_latest_for_date,
    case when b.run_date = max(b.run_date) over (partition by b.pipeline_id) then 1 else 0 end as is_on_latest_date
from base b;

-- One row per pipeline: the latest run and a health status. Pipelines in the job inventory
-- that never ran show as NEVER_RUN, so a missing job is visible.
create view obs.dash_pipeline_status as
with ranked as (
    select r.*, row_number() over (partition by pipeline_id order by start_ts desc, pipeline_run_id desc) as rn
    from obs.dash_runs r
),
recent as (
    select
        pipeline_id,
        count(*) as runs_last_7_days,
        sum(case when status = 'FAILED' then 1 else 0 end) as failed_runs_last_7_days,
        sum(case when sla_breached = 'Yes' then 1 else 0 end) as sla_breaches_last_7_days
    from obs.dash_runs
    where start_ts >= dateadd(day, -7, getdate())
    group by pipeline_id
),
last_success as (
    select pipeline_id, max(end_ts) as last_success_ts
    from obs.dash_runs
    where status = 'SUCCESS'
    group by pipeline_id
)
select
    coalesce(p.pipeline_id, r.pipeline_id) as pipeline_id,
    coalesce(p.pipeline_business_name, r.pipeline_business_name) as pipeline_business_name,
    p.pipeline_description,
    p.owner,
    p.domain,
    p.criticality,
    p.schedule,
    p.sla_minutes,
    case when coalesce(p.pipeline_active, true) then 'Yes' else 'No' end as pipeline_active,
    case when p.pipeline_id is not null then 'Yes' else 'No' end as registered,
    case
        when r.pipeline_run_id is null then 'NEVER_RUN'
        when r.status = 'RUNNING' then 'RUNNING'
        when r.status = 'FAILED' then 'FAILED'
        when r.dq_status in ('WARN', 'ERROR') then 'SUCCEEDED_WITH_WARNINGS'
        when r.start_ts < dateadd(day, -7, getdate()) then 'NO_RECENT_RUN'
        else 'HEALTHY'
    end as health,
    r.pipeline_run_id as last_pipeline_run_id,
    r.run_id as last_run_id,
    r.run_date as last_run_date,
    r.status as last_run_status,
    r.start_ts as last_run_start_ts,
    r.end_ts as last_run_end_ts,
    r.duration_minutes as last_run_duration_minutes,
    r.sla_breached as last_run_sla_breached,
    r.dq_status as last_run_dq_status,
    r.bad_records as last_run_bad_records,
    r.error_message as last_run_error,
    r.triage_summary as last_run_triage_summary,
    r.airflow_run_url as last_run_airflow_url,
    s.last_success_ts,
    datediff(hour, r.start_ts, getdate()) as hours_since_last_run,
    coalesce(c.runs_last_7_days, 0) as runs_last_7_days,
    coalesce(c.failed_runs_last_7_days, 0) as failed_runs_last_7_days,
    coalesce(c.sla_breaches_last_7_days, 0) as sla_breaches_last_7_days
from obs.pipelines p
full outer join (select * from ranked where rn = 1) r on r.pipeline_id = p.pipeline_id
left join last_success s on s.pipeline_id = coalesce(p.pipeline_id, r.pipeline_id)
left join recent c on c.pipeline_id = coalesce(p.pipeline_id, r.pipeline_id);

-- One row per step attempt, with the run's business date and outcome, and what about it needs
-- attention: the attempt failed or was retried, or its rules failed or warned (each rule's latest
-- evaluation in the run counts, against the attempt that made it).
create view obs.dash_step_attempts as
with rule_results as (
    select
        q.pipeline_run_id, q.step_id, q.attempt, q.status,
        coalesce(d.rule_name, q.rule_id) as rule_name,
        row_number() over (partition by q.pipeline_run_id, q.rule_id order by q.evaluated_at desc, q.dq_result_id) as rn
    from obs.dq_stats q
    left join obs.dq_rules d on d.rule_id = q.rule_id
),
rules as (
    select
        pipeline_run_id, step_id, attempt,
        -- ERROR (a check that couldn't run) counts as a warning, as in the pipeline's health.
        sum(case when status = 'FAIL' then 1 else 0 end) as rules_failed,
        sum(case when status in ('WARN', 'ERROR') then 1 else 0 end) as rules_warned,
        max(case when status = 'FAIL' then rule_name end) as failed_rule,
        max(case when status in ('WARN', 'ERROR') then rule_name end) as warned_rule
    from rule_results
    where rn = 1
    group by pipeline_run_id, step_id, attempt
),
steps as (
    select
        s.*,
        coalesce(q.rules_failed, 0) as rules_failed,
        coalesce(q.rules_warned, 0) as rules_warned,
        q.failed_rule,
        q.warned_rule,
        case
            when s.status = 'FAILED' then 0
            when q.rules_failed > 0 then 1
            when s.status = 'UP_FOR_RETRY' then 2
            when q.rules_warned > 0 then 3
            when s.status = 'RUNNING' then 4
            else 5
        end as attention_order
    from obs.run_stats s
    left join rules q on q.pipeline_run_id = s.pipeline_run_id and q.step_id = s.step_id and q.attempt = s.attempt
)
select
    s.pipeline_run_id,
    s.pipeline_id,
    s.pipeline_business_name,
    s.run_id,
    r.run_date,
    r.status as run_status,
    s.step_id,
    s.step_business_name,
    s.step_order,
    s.step_type,
    s.parent_step_id,
    s.attempt,
    s.map_index,
    s.status,
    s.start_ts,
    s.end_ts,
    s.duration_seconds,
    s.records_read,
    s.records_inserted,
    s.records_updated,
    s.records_rejected,
    s.error_message,
    s.airflow_log_url,
    s.cloudwatch_log_url,
    s.dbt_log_url,
    s.dbt_artifacts_url,
    case when s.registered then 'Yes' else 'No' end as registered,
    r.run_key,
    r.run_date_key,
    r.is_latest_run,
    r.is_latest_for_date,
    s.rules_failed,
    s.rules_warned,
    -- What needs attention, worst first (null: nothing); the step list sorts by attention_order.
    case s.attention_order
        when 0 then 'Failed'
        when 1 then 'Rules failed'
        when 2 then 'Retried'
        when 3 then 'Rule warnings'
        when 4 then 'Running'
    end as attention,
    s.attention_order,
    case
        when s.attention_order in (0, 2) then coalesce(s.error_message, s.status)
        when s.attention_order = 1 then cast(s.rules_failed as varchar(10))
            || case when s.rules_failed = 1 then ' rule failed: ' else ' rules failed, including: ' end || s.failed_rule
        when s.attention_order = 3 then cast(s.rules_warned as varchar(10))
            || case when s.rules_warned = 1 then ' rule warning: ' else ' rule warnings, including: ' end || s.warned_rule
        when s.attention_order = 4 then 'Still running'
    end as issue
from steps s
left join obs.dash_runs r on r.pipeline_run_id = s.pipeline_run_id;

-- One row per rule evaluation, with business names and links to the evidence.
create view obs.dash_dq_results as
with links as (
    select
        dq_result_id,
        max(case when log_type = 'airflow_ui' then url end) as airflow_log_url,
        max(case when log_type = 'cloudwatch' then url end) as cloudwatch_log_url,
        max(case when log_type = 'ai_transcript' then url end) as ai_transcript_url,
        max(case when log_type = 'redshift_query' then reference end) as redshift_statement_id
    from obs.dq_logs
    group by dq_result_id
)
select
    s.dq_result_id,
    s.pipeline_run_id,
    s.pipeline_id,
    coalesce(p.pipeline_business_name, s.pipeline_id) as pipeline_business_name,
    s.run_id,
    r.run_date,
    r.status as run_status,
    s.step_id,
    coalesce(i.step_business_name, s.step_id) as step_business_name,
    s.attempt,
    s.rule_id,
    coalesce(d.rule_name, s.rule_id) as rule_name,
    d.description as rule_description,
    s.rule_type,
    s.category,
    s.severity,
    s.table_name,
    s.status,
    s.message,
    s.observed_value,
    s.expected_value,
    s.rows_checked,
    s.rows_failed,
    s.rows_quarantined,
    round(100.0 * s.rows_failed / nullif(s.rows_checked, 0), 4) as failed_pct,
    s.ai_verdict,
    s.ai_confidence,
    s.ai_summary,
    json_array_length(nullif(json_serialize(s.ai_findings), 'null')) as ai_finding_count,
    s.model_id,
    s.prompt_version,
    case when s.cached then 'Yes' when not s.cached then 'No' end as cached,
    s.evaluated_at,
    case when row_number() over (partition by s.pipeline_run_id, s.rule_id order by s.evaluated_at desc, s.dq_result_id) = 1
         then 1 else 0 end as is_latest,
    l.airflow_log_url,
    l.cloudwatch_log_url,
    l.ai_transcript_url,
    l.redshift_statement_id,
    r.run_key,
    r.run_date_key,
    r.is_latest_run,
    r.is_latest_for_date
from obs.dq_stats s
left join obs.dq_rules d on d.rule_id = s.rule_id
left join obs.job_inventory i on i.pipeline_id = s.pipeline_id and i.step_id = s.step_id
left join obs.pipelines p on p.pipeline_id = s.pipeline_id
left join obs.dash_runs r on r.pipeline_run_id = s.pipeline_run_id
left join links l on l.dq_result_id = s.dq_result_id;

-- AI triage of runs that failed or had warnings, with a link to the model transcript in the
-- S3 console. The console region is taken from the run's CloudWatch log links.
create view obs.dash_triage as
with regions as (
    select pipeline_run_id, max(split_part(split_part(url, '://', 2), '.', 1)) as region
    from obs.run_logs
    where log_type = 'cloudwatch'
    group by pipeline_run_id
),
parts as (
    select t.*, split_part(substring(t.transcript_uri, 6), '/', 1) as transcript_bucket
    from obs.run_triage t
)
select
    t.triage_id,
    t.pipeline_run_id,
    t.pipeline_id,
    coalesce(p.pipeline_business_name, t.pipeline_id) as pipeline_business_name,
    t.run_id,
    r.run_date,
    r.status as run_status,
    t.run_outcome,
    t.status,
    t.category,
    t.likely_cause,
    t.summary,
    json_serialize(t.suggested_actions) as suggested_actions,
    t.model_id,
    t.prompt_version,
    t.error_message,
    t.created_at,
    case when t.transcript_uri is not null and g.region is not null then
        'https://' || g.region || '.console.aws.amazon.com/s3/object/' || t.transcript_bucket
        || '?region=' || g.region || '&bucketType=general&prefix='
        || replace(replace(replace(replace(replace(
               substring(t.transcript_uri, 7 + len(t.transcript_bucket)),
               '%', '%25'), '/', '%2F'), '+', '%2B'), ':', '%3A'), '=', '%3D')
    end as transcript_url,
    r.run_key,
    r.run_date_key,
    r.is_latest_run,
    r.is_latest_for_date
from parts t
left join regions g on g.pipeline_run_id = t.pipeline_run_id
left join obs.pipelines p on p.pipeline_id = t.pipeline_id
left join obs.dash_runs r on r.pipeline_run_id = t.pipeline_run_id;

-- Quarantined rows, with the run's business date and business names.
create view obs.dash_bad_records as
select
    b.bad_record_id,
    b.pipeline_run_id,
    b.pipeline_id,
    coalesce(p.pipeline_business_name, b.pipeline_id) as pipeline_business_name,
    r.run_date,
    b.step_id,
    coalesce(i.step_business_name, b.step_id) as step_business_name,
    b.attempt,
    b.source_table,
    b.target_table,
    b.record_key,
    json_serialize(b.record) as record,
    json_serialize(b.failed_rule_ids) as failed_rule_ids,
    b.status,
    b.quarantined_at,
    -- 1 for rows of the step's latest attempt that quarantined rows (what the run's bad_records counts).
    case when b.attempt = max(b.attempt) over (partition by b.pipeline_run_id, b.step_id) then 1 else 0 end as is_latest_attempt,
    r.run_key,
    r.run_date_key,
    r.is_latest_run,
    r.is_latest_for_date
from dq.bad_records b
left join obs.pipelines p on p.pipeline_id = b.pipeline_id
left join obs.job_inventory i on i.pipeline_id = b.pipeline_id and i.step_id = b.step_id
left join obs.dash_runs r on r.pipeline_run_id = b.pipeline_run_id;

-- One row per pipeline and date key, for the dashboard's first level: date_key 'Latest' holds each
-- pipeline's latest run, and each YYYY-MM-DD date its latest run on that date. Every pipeline appears
-- for every date key, so a pipeline that didn't run shows as NEVER_RUN (Latest) or NO_RUN (a date).
create view obs.dash_pipeline_days as
with pipes as (
    select pipeline_id, pipeline_business_name, owner, criticality, sla_minutes, 'Yes' as registered
    from obs.pipelines
    union all
    select distinct r.pipeline_id, r.pipeline_business_name, cast(null as varchar(250)), cast(null as varchar(20)),
           cast(null as integer), 'No'
    from obs.dash_runs r
    where r.pipeline_id not in (select pipeline_id from obs.pipelines)
),
date_keys as (
    select cast('Latest' as varchar(10)) as date_key
    union
    select distinct cast(run_date_key as varchar(10)) from obs.dash_runs where run_date_key is not null
),
chosen as (
    select cast('Latest' as varchar(10)) as date_key, r.* from obs.dash_runs r where r.is_latest_run = 1
    union all
    select cast(r.run_date_key as varchar(10)) as date_key, r.* from obs.dash_runs r where r.is_latest_for_date = 1
),
runs_per_date as (
    select pipeline_id, run_date_key, count(*) as runs from obs.dash_runs group by pipeline_id, run_date_key
),
rows_ as (
    select
        p.pipeline_id,
        p.pipeline_business_name,
        p.owner,
        p.criticality,
        p.sla_minutes,
        p.registered,
        d.date_key,
        case
            when c.pipeline_run_id is null then case when d.date_key = 'Latest' then 'NEVER_RUN' else 'NO_RUN' end
            when c.status = 'RUNNING' then 'RUNNING'
            when c.status = 'FAILED' then 'FAILED'
            when c.dq_status in ('WARN', 'ERROR') then 'SUCCEEDED_WITH_WARNINGS'
            else 'HEALTHY'
        end as health,
        c.pipeline_run_id,
        coalesce(c.run_key, 'Latest') as run_key,
        c.run_date,
        c.status,
        c.start_ts,
        c.duration_minutes,
        c.sla_breached,
        c.dq_status,
        c.rules_evaluated,
        c.rules_passed,
        c.rules_warned,
        c.rules_failed,
        c.rules_errored,
        c.failed_attempts,
        c.retried_attempts,
        c.ai_checks,
        c.ai_checks_flagged,
        c.ai_findings,
        c.bad_records,
        c.triage_category,
        c.triage_summary,
        c.error_message,
        c.airflow_run_url,
        coalesce(n.runs, 0) as runs_on_date
    from pipes p
    cross join date_keys d
    left join chosen c on c.pipeline_id = p.pipeline_id and c.date_key = d.date_key
    left join runs_per_date n on n.pipeline_id = p.pipeline_id and n.run_date_key = c.run_date_key
)
select
    r.*,
    -- What needs attention, worst first (the dashboard's chart and the list's sort order).
    case
        when r.health = 'FAILED' then 'Failed'
        when r.health = 'SUCCEEDED_WITH_WARNINGS' then 'Succeeded with warnings'
        when r.health in ('NEVER_RUN', 'NO_RUN') then 'No run'
        when r.health = 'RUNNING' then 'Running'
        else 'Healthy'
    end as attention,
    case
        when r.health = 'FAILED' then 0
        when r.health = 'SUCCEEDED_WITH_WARNINGS' then 1
        when r.health in ('NEVER_RUN', 'NO_RUN') then 2
        when r.health = 'RUNNING' then 3
        else 4
    end as attention_order
from rows_ r;

-- The dashboard's "What needs attention" table: for each date key (as in dash_pipeline_days)
-- and pipeline that isn't healthy, the steps of its run that need attention (each step's worst
-- attempt), or one row without a step when none does (no run, or a problem of the whole run).
create view obs.dash_attention as
with affected as (
    select
        s.pipeline_run_id, s.step_id, s.step_business_name, s.status, s.attention, s.attention_order, s.issue,
        row_number() over (partition by s.pipeline_run_id, s.step_id
                           order by s.attention_order, s.attempt desc, s.map_index) as rn
    from obs.dash_step_attempts s
    where s.attention_order < 5
)
select
    d.date_key,
    d.pipeline_id,
    d.pipeline_business_name,
    d.owner,
    d.criticality,
    d.health,
    d.attention,
    d.attention_order,
    d.pipeline_run_id,
    d.run_key,
    d.run_date,
    d.status as run_status,
    d.start_ts,
    a.step_id,
    a.step_business_name,
    a.status as step_status,
    a.attention as step_attention,
    coalesce(a.attention_order, 9) as step_attention_order,
    coalesce(a.issue, case
        when d.health = 'NEVER_RUN' then 'Has never run'
        when d.health = 'NO_RUN' then 'No run on this date'
        when d.health = 'RUNNING' then 'Still running'
        when d.error_message is not null then d.error_message
        else 'Data quality: ' || d.dq_status
    end) as issue
from obs.dash_pipeline_days d
left join affected a on a.pipeline_run_id = d.pipeline_run_id and a.rn = 1
where d.health <> 'HEALTHY';

-- Values of the dashboard's Pipeline picker: 'All', then every pipeline.
create view obs.dash_pipeline_choices as
select cast('All' as varchar(500)) as pipeline_choice, 0 as sort_order
union all
select distinct pipeline_business_name, 1 from obs.dash_pipeline_days;

-- Values of the dashboard's Step picker, per value of the Pipeline picker (the Step picker shows the
-- chosen pipeline's): 'All', then the pipeline's steps in their order; for pipeline 'All', every step.
create view obs.dash_step_choices as
with steps as (
    select pipeline_business_name, step_business_name, min(coalesce(step_order, 999)) as step_order
    from obs.dash_step_attempts
    group by pipeline_business_name, step_business_name
    union
    select p.pipeline_business_name, i.step_business_name, min(coalesce(i.step_order, 999))
    from obs.job_inventory i
    join obs.pipelines p on p.pipeline_id = i.pipeline_id
    group by p.pipeline_business_name, i.step_business_name
),
per_pipeline as (
    select pipeline_business_name, step_business_name, min(step_order) as step_order from steps group by 1, 2
),
choices as (
    select cast(pipeline_business_name as varchar(500)) as pipeline_choice,
           cast(step_business_name as varchar(500)) as step_choice, step_order
    from per_pipeline
    union all
    select cast('All' as varchar(500)), cast(step_business_name as varchar(500)), min(step_order)
    from per_pipeline
    group by step_business_name
)
select pipeline_choice, step_choice,
       row_number() over (partition by pipeline_choice order by step_order, step_choice) as sort_order
from choices
union all
select pipeline_choice, cast('All' as varchar(500)), 0
from (select distinct pipeline_choice from choices union select cast('All' as varchar(500))) c;
