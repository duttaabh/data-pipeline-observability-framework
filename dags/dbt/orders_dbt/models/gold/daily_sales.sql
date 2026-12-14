{#
  Daily revenue by country, for one order date per run (var "order_date", YYYY-MM-DD).
  Business definition: revenue per store-local order date and country, in local currency,
  excluding cancelled orders. Returned orders still count (refunds are handled downstream).
  delete+insert replaces only the run's date, so re-running a day is safe.
  Demo only: var "demo_logic_bug" breaks the business definition on purpose.
  - include_cancelled: totals no longer match silver; the aggregate.validate reconciliation
    catches it (scenario 6).
  - avg_per_customer: totals still match, but avg_order_value is revenue per customer instead
    of per order; only the AI logic check catches it (scenario 7).
#}
{%- set bug = var("demo_logic_bug", "none") %}
{{
  config(
    materialized='incremental',
    incremental_strategy='delete+insert',
    unique_key=['order_date', 'country'],
    sort='order_date',
    on_schema_change='fail'
  )
}}

with orders as (
    select order_date, country, currency, {%- if bug == "avg_per_customer" %} customer_id,{%- endif %} amount
    from {{ source('silver', 'orders') }}
    where order_date = '{{ var("order_date") }}'
    {%- if bug != "include_cancelled" %}
      and status <> 'cancelled'
    {%- endif %}
)

select
    order_date,
    country,
    max(currency) as currency,
    count(*) as order_count,
    sum(amount) as revenue,
    {%- if bug == "avg_per_customer" %}
    round(sum(amount) / nullif(count(distinct customer_id), 0), 2) as avg_order_value
    {%- else %}
    round(sum(amount) / nullif(count(*), 0), 2) as avg_order_value
    {%- endif %}
from orders
group by order_date, country
