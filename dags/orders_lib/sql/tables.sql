-- Tables owned by orders_pipeline. The pipeline creates them if they don't exist (its database
-- role has CREATE on these schemas), so a new environment needs no manual DDL.

-- One run's raw extract. Every column is text so bad values can't break the COPY.
create table if not exists staging.orders (
    order_id     varchar(256),
    customer_id  varchar(256),
    order_ts     varchar(256),
    amount       varchar(256),
    currency     varchar(256),
    status       varchar(256),
    country      varchar(256),
    channel      varchar(256)
);

-- Countries the business operates in, with their store-local offset from UTC.
create table if not exists silver.countries (
    country             char(2)   not null,
    currency            char(3)   not null,
    utc_offset_minutes  integer   not null,
    primary key (country)
);

-- Known customers, reloaded each run from the customers file. Reference data for the
-- orders_known_customer rule. Small enough to copy to every node.
create table if not exists silver.customers (
    customer_id  varchar(20)  not null,
    country      char(2)      not null,
    signup_date  date         not null,
    primary key (customer_id)
) diststyle all;

create table if not exists silver.orders (
    order_id          varchar(36)     not null,
    customer_id       varchar(20)     not null,
    order_ts          timestamp       not null,
    order_date        date            not null,
    amount            decimal(14,2)   not null,
    currency          char(3)         not null,
    status            varchar(20)     not null,
    country           char(2)         not null,
    channel           varchar(20),
    source_file_date  date            not null,
    pipeline_run_id   varchar(500)    not null,
    loaded_at         timestamp       not null,
    primary key (order_id)
) distkey (order_id) sortkey (order_date);

create table if not exists gold.daily_sales (
    order_date        date            not null,
    country           char(2)         not null,
    currency          char(3)         not null,
    order_count       bigint          not null,
    revenue           decimal(18,2)   not null,
    avg_order_value   decimal(18,2),
    pipeline_run_id   varchar(500)    not null,
    published_at      timestamp       not null,
    primary key (order_date, country)
) sortkey (order_date);
