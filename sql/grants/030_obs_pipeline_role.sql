-- Permissions for pipelines, through the database role obs_pipeline.
-- `scripts/warehouse.py setup` creates the role if needed, runs these grants, and grants the
-- role to the MWAA execution role's database user ("IAMR:<role name>").

grant usage on schema obs to role obs_pipeline;
grant select, insert on table obs.run_events, obs.run_logs to role obs_pipeline;
grant select on table obs.job_inventory, obs.pipelines, obs.run_stats, obs.pipeline_run_stats to role obs_pipeline;

-- Pipeline data: the pipelines (and dbt) create the tables they own in these schemas.
grant usage, create on schema staging, silver, gold_audit, gold to role obs_pipeline;

-- Data quality: read rules, write results and quarantined rows.
grant select on table obs.dq_rules to role obs_pipeline;
grant select, insert on table obs.dq_stats, obs.dq_logs to role obs_pipeline;
grant usage on schema dq to role obs_pipeline;
grant select, insert on table dq.bad_records to role obs_pipeline;
-- AI failure triage results.
grant select, insert on table obs.run_triage to role obs_pipeline;
-- Each run's business date, so a pipeline can check its upstream pipelines' runs for a date
-- (customer_orders' check_upstream).
grant select on table obs.run_info to role obs_pipeline;
-- Dashboards: the QuickSight database user (role obs_reader) reads only the dashboard views.
-- Redshift checks schema USAGE for every schema a view reads from, even though table access
-- goes through the view owner, so the role also needs USAGE (but no SELECT) on dq.
grant usage on schema obs, dq to role obs_reader;
grant select on table obs.dash_runs, obs.dash_pipeline_status, obs.dash_pipeline_days, obs.dash_step_attempts,
    obs.dash_dq_results, obs.dash_triage, obs.dash_bad_records, obs.dash_pipeline_choices, obs.dash_attention,
    obs.dash_step_choices to role obs_reader;
-- The empty svv_table_info stand-in QuickSight's row-count probe reads (sql/ddl/050_dashboard_reader.sql).
grant usage on schema obs_reader_meta to role obs_reader;
grant select on table obs_reader_meta.svv_table_info to role obs_reader;
