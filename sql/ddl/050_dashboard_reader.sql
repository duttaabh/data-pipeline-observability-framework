-- QuickSight asks Redshift for row counts of the tables behind each dataset with
-- `SELECT "table", "tbl_rows" FROM "svv_table_info" WHERE "table" IN (...)`. The real system view
-- lists every table in the database, so the dashboard user isn't granted it; when the query fails,
-- QuickSight's filter controls fail with a generic SQL exception. This empty stand-in answers the
-- query instead. `scripts/warehouse.py setup` puts its schema first on the dashboard user's
-- search_path.
create schema if not exists obs_reader_meta;

create or replace view obs_reader_meta.svv_table_info as
select cast(null as varchar(128)) as "table", cast(null as bigint) as tbl_rows
where 1 = 0;
