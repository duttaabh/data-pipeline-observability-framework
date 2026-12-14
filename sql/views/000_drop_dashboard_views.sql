-- Dashboard views (030_dashboard_views.sql) depend on the reporting views in 020, so they are
-- dropped first; `scripts/warehouse.py setup` then recreates both files in order.

drop view if exists obs.dash_step_choices;
drop view if exists obs.dash_attention;
drop view if exists obs.dash_pipeline_choices;
drop view if exists obs.dash_pipeline_days;
drop view if exists obs.dash_bad_records;
drop view if exists obs.dash_triage;
drop view if exists obs.dash_dq_results;
drop view if exists obs.dash_step_attempts;
drop view if exists obs.dash_pipeline_status;
drop view if exists obs.dash_runs;
drop view if exists obs.run_info;
