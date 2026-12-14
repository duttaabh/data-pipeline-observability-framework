-- AI failure triage: one row per triaged pipeline run (and triage attempt).
-- Written by obs_sdk.ai.triage_run at the end of a run that failed or had warnings.
-- The AI rules' own results are in obs.dq_stats (ai_* columns) and obs.dq_logs (ai_transcript).
create table if not exists obs.run_triage (
    triage_id          varchar(36)     not null,
    pipeline_run_id    varchar(500)    not null,
    pipeline_id        varchar(250)    not null,
    run_id             varchar(250)    not null,
    step_id            varchar(250)    not null,   -- the task that ran the triage
    attempt            integer         not null,
    run_outcome        varchar(30)     not null,   -- FAILED, SUCCEEDED_WITH_WARNINGS
    status             varchar(10)     not null,   -- DONE, ERROR
    category           varchar(30),                -- source_data, schema_change, transformation_logic, ...
    likely_cause       varchar(4000),
    summary            varchar(4000),
    evidence           super,                      -- keys of the facts the model relied on
    suggested_actions  super,
    model_id           varchar(200),
    prompt_version     varchar(50),
    transcript_uri     varchar(1000),
    error_message      varchar(4000),
    created_at         timestamp       not null,
    primary key (triage_id)
);
