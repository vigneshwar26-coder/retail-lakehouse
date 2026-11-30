-- One row per real customer: current address (from latest order) + order stats.
-- Used by dim_customer (current view) AND the SCD2 snapshot (history).
with customer_orders as (
    select
        c.customer_unique_id,
        c.zip_code_prefix,
        c.city,
        c.state,
        o.purchased_at,
        row_number() over (
            partition by c.customer_unique_id
            order by o.purchased_at desc, o.order_id desc
        ) as rn
    from {{ ref('stg_customers') }} c
    join {{ ref('stg_orders') }} o on o.customer_id = c.customer_id
),
stats as (
    select
        customer_unique_id,
        min(purchased_at) as first_order_at,
        max(purchased_at) as last_order_at,
        count(*)          as total_orders
    from customer_orders
    group by customer_unique_id
)
select
    co.customer_unique_id,
    co.zip_code_prefix,
    co.city,
    co.state,
    s.first_order_at,
    s.last_order_at,
    s.total_orders
from customer_orders co
join stats s on s.customer_unique_id = co.customer_unique_id
where co.rn = 1
