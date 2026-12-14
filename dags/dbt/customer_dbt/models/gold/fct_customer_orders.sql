{#
  Customer orders fact for one order date per run (var "order_date", YYYY-MM-DD).
  Business definition: every order of the date (all statuses), with the customer version valid
  on the order's store-local date: valid_from <= order_date < valid_to. A table that holds only
  the run's date; publish copies it to gold.fct_customer_orders.
  Demo only: var "demo_logic_bug" = strict_validity compares valid_from < order_date, so orders
  of customers whose new version starts that day get no version (the validate rule catches it).
#}
{%- set bug = var("demo_logic_bug", "none") %}
{{
  config(
    materialized='table',
    dist='customer_id',
    sort='order_date'
  )
}}
select
    o.order_id,
    o.order_date,
    o.order_ts,
    d.customer_sk,
    o.customer_id,
    d.segment as customer_segment,
    d.loyalty_tier as customer_loyalty_tier,
    o.country,
    o.channel,
    o.status,
    o.currency,
    o.amount
from {{ source('silver', 'orders') }} o
left join {{ source('gold', 'dim_customer') }} d
    on d.customer_id = o.customer_id
    {%- if bug == "strict_validity" %}
   and d.valid_from < o.order_date
    {%- else %}
   and d.valid_from <= o.order_date
    {%- endif %}
   and o.order_date < d.valid_to
where o.order_date = '{{ var("order_date") }}'
