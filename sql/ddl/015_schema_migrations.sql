-- Records which files in sql/migrations have been applied (by scripts/warehouse.py setup).
-- Rule for this repo: sql/ddl files may add new tables, but changes to existing tables go in
-- sql/migrations, so deployed databases are altered rather than recreated.

create table if not exists obs.schema_migrations (
    version     varchar(200)  not null,
    applied_at  timestamp     not null,
    primary key (version)
);
