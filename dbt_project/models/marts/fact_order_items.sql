-- Grain: one row per order item. INCREMENTAL: only new/recent orders are processed each run.
{{
    config(
        materialized='incremental',
        unique_key=['order_id', 'order_item_id'],
        incremental_strategy='delete+insert',
        on_schema_change='append_new_columns'
    )
}}
with items as (
    select * from {{ ref('stg_order_items') }}
),
orders as (
    select order_id, customer_id, order_status, purchased_at from {{ ref('stg_orders') }}
),
customers as (
    select customer_id, customer_unique_id from {{ ref('stg_customers') }}
)
select
    {{ dbt_utils.generate_surrogate_key(['i.order_id', 'i.order_item_id']) }} as order_item_key,
    i.order_id,
    i.order_item_id,
    {{ dbt_utils.generate_surrogate_key(['c.customer_unique_id']) }} as customer_key,
    {{ dbt_utils.generate_surrogate_key(['i.product_id']) }}          as product_key,
    {{ dbt_utils.generate_surrogate_key(['i.seller_id']) }}           as seller_key,
    cast(strftime(o.purchased_at, '%Y%m%d') as integer)              as order_date_key,
    o.order_status,
    o.purchased_at,
    i.shipping_limit_at,
    i.price,
    i.freight_value,
    i.price + i.freight_value as item_total,
    current_timestamp         as _dbt_loaded_at
from items i
join orders o    on o.order_id = i.order_id
join customers c on c.customer_id = o.customer_id
{% if is_incremental() %}
-- Only orders newer than what we already have, minus a 3-day safety window for late data
where o.purchased_at >= (select max(purchased_at) - interval 3 day from {{ this }})
{% endif %}
