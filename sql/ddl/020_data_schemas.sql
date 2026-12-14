-- Schemas for pipeline data. The pipelines create and own their tables in these schemas
-- (obs_pipeline has USAGE and CREATE on them, see sql/grants/).

create schema if not exists staging;
create schema if not exists silver;
create schema if not exists gold_audit;
create schema if not exists gold;
