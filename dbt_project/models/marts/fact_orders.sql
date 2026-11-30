-- Grain: one row per order. Values in BRL plus USD and INR (FX rate of the purchase date).
with orders as (
    select * from {{ ref('stg_orders') }}
),
customers as (
    select customer_id, customer_unique_id from {{ ref('stg_customers') }}
),
items as (
    select
        order_id,
        count(*)           as item_count,
        sum(price)         as items_value,
        sum(freight_value) as freight_value
    from {{ ref('stg_order_items') }}
    group by order_id
),
payments as (
    select
        order_id,
        sum(payment_value)                         as payment_value,
        count(*)                                   as payment_count,
        max(payment_installments)                  as max_installments,
        arg_min(payment_type, payment_sequential)  as primary_payment_type
    from {{ ref('stg_order_payments') }}
    group by order_id
),
reviews as (
    select order_id, review_score from {{ ref('stg_order_reviews') }}
),
fx as (
    -- one row per date with both rates side by side
    select
        rate_date,
        max(case when quote_currency = 'USD' then rate end) as brl_to_usd,
        max(case when quote_currency = 'INR' then rate end) as brl_to_inr
    from {{ ref('stg_fx_rates') }}
    where base_currency = 'BRL'
    group by rate_date
),
base as (
    select
        o.order_id,
        {{ dbt_utils.generate_surrogate_key(['c.customer_unique_id']) }} as customer_key,
        cast(strftime(o.purchased_at, '%Y%m%d') as integer)              as order_date_key,
        o.order_status,
        o.purchased_at,
        o.approved_at,
        o.shipped_at,
        o.delivered_at,
        o.estimated_delivery_at,
        coalesce(i.item_count, 0)                                  as item_count,
        coalesce(i.items_value, 0)                                 as items_value,
        coalesce(i.freight_value, 0)                               as freight_value,
        coalesce(i.items_value, 0) + coalesce(i.freight_value, 0)  as order_value,
        coalesce(p.payment_value, 0)                               as payment_value,
        p.payment_count,
        p.max_installments,
        p.primary_payment_type,
        r.review_score,
        date_diff('day', o.purchased_at, o.delivered_at)           as delivery_days,
        case when o.delivered_at is null then null
             else cast(o.delivered_at as date) > cast(o.estimated_delivery_at as date)
        end                                                        as is_late,
        o.order_status = 'delivered'                               as is_delivered,
        o.order_status not in ('canceled', 'unavailable')          as is_revenue_order
    from orders o
    join customers c     on c.customer_id = o.customer_id
    left join items i    on i.order_id = o.order_id
    left join payments p on p.order_id = o.order_id
    left join reviews r  on r.order_id = o.order_id
)
select
    b.*,
    fx.rate_date                                   as fx_rate_date,
    round(b.order_value * fx.brl_to_usd, 2)        as order_value_usd,
    round(b.order_value * fx.brl_to_inr, 2)        as order_value_inr
from base b
-- ASOF join: the latest rate ON OR BEFORE the purchase date (handles weekends/holidays)
asof left join fx on cast(b.purchased_at as date) >= fx.rate_date
