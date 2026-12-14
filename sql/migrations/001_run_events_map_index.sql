-- Phase 3: identify instances of mapped Airflow tasks (e.g. one generator task per file part).
alter table obs.run_events add column map_index integer;
alter table obs.run_logs add column map_index integer;
