-- Tables owned by customer_dimension and customer_orders. The pipelines create them if they
-- don't exist (their database role has CREATE on these schemas), so a new environment needs no
-- manual DDL.

-- One day's raw change file. Every column is text so bad values can't break the COPY.
create table if not exists staging.customer_changes (
    customer_id   varchar(256),
    change_type   varchar(256),
    full_name     varchar(256),
    email         varchar(256),
    segment       varchar(256),
    loyalty_tier  varchar(256),
    country       varchar(256),
    signup_date   varchar(256),
    changed_at    varchar(256)
);

-- The CRM snapshot, loaded once to start the dimension.
create table if not exists staging.customer_snapshot (
    customer_id   varchar(20)   not null,
    full_name     varchar(100)  not null,
    email         varchar(200)  not null,
    segment       varchar(20)   not null,
    loyalty_tier  varchar(20)   not null,
    country       char(2)       not null,
    signup_date   date          not null
);

-- Every applied change, one row per customer and business date (the clean rows of each day).
create table if not exists silver.customer_changes (
    business_date    date           not null,
    customer_id      varchar(20)    not null,
    change_type      varchar(10)    not null,
    full_name        varchar(100)   not null,
    email            varchar(200)   not null,
    segment          varchar(20)    not null,
    loyalty_tier     varchar(20)    not null,
    country          char(2)        not null,
    signup_date      date           not null,
    changed_at       timestamp      not null,
    attributes_hash  char(32)       not null,
    pipeline_run_id  varchar(500)   not null,
    loaded_at        timestamp      not null,
    primary key (business_date, customer_id)
) distkey (customer_id) sortkey (business_date);

-- The customer dimension, SCD type 2: one row per version of a customer. A version is valid
-- from valid_from (inclusive) to valid_to (exclusive); the current one ends 9999-12-31.
-- gold_audit.dim_customer is the next state, built and checked before publish replaces gold.
create table if not exists gold.dim_customer (
    customer_sk      varchar(40)    not null,
    customer_id      varchar(20)    not null,
    full_name        varchar(100)   not null,
    email            varchar(200)   not null,
    segment          varchar(20)    not null,
    loyalty_tier     varchar(20)    not null,
    country          char(2)        not null,
    signup_date      date           not null,
    valid_from       date           not null,
    valid_to         date           not null,
    is_current       boolean        not null,
    change_type      varchar(10)    not null,
    attributes_hash  char(32)       not null,
    pipeline_run_id  varchar(500)   not null,
    loaded_at        timestamp      not null,
    primary key (customer_sk)
) distkey (customer_id) sortkey (customer_id, valid_from);

create table if not exists gold_audit.dim_customer (
    customer_sk      varchar(40)    not null,
    customer_id      varchar(20)    not null,
    full_name        varchar(100)   not null,
    email            varchar(200)   not null,
    segment          varchar(20)    not null,
    loyalty_tier     varchar(20)    not null,
    country          char(2)        not null,
    signup_date      date           not null,
    valid_from       date           not null,
    valid_to         date           not null,
    is_current       boolean        not null,
    change_type      varchar(10)    not null,
    attributes_hash  char(32)       not null,
    pipeline_run_id  varchar(500)   not null,
    loaded_at        timestamp      not null
) distkey (customer_id) sortkey (customer_id, valid_from);

-- The business dates whose changes are in gold.dim_customer: what customer_orders checks.
create table if not exists gold.dim_customer_loads (
    business_date    date           not null,
    customers        bigint         not null,
    versions         bigint         not null,
    new_customers    bigint         not null,
    new_versions     bigint         not null,
    unchanged        bigint         not null,
    pipeline_run_id  varchar(500)   not null,
    published_at     timestamp      not null,
    primary key (business_date)
);

-- One row per order, with the customer version that was current on the order's store-local date.
create table if not exists gold.fct_customer_orders (
    order_id               varchar(36)     not null,
    order_date             date            not null,
    order_ts               timestamp       not null,
    customer_sk            varchar(40),
    customer_id            varchar(20)     not null,
    customer_segment       varchar(20),
    customer_loyalty_tier  varchar(20),
    country                char(2)         not null,
    channel                varchar(20),
    status                 varchar(20)     not null,
    currency               char(3)         not null,
    amount                 decimal(14,2)   not null,
    pipeline_run_id        varchar(500)    not null,
    published_at           timestamp       not null,
    primary key (order_id)
) distkey (customer_id) sortkey (order_date);
