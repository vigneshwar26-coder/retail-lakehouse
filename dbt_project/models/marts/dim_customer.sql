-- One row per REAL customer (customer_unique_id), not per order.
-- Address = the one on their most recent order.
with customers as (
    select * from {{ ref('stg_customers') }}
),
orders as (
    select order_id, customer_id, purchased_at from {{ ref('stg_orders') }}
),
geo as (
    select * from {{ ref('stg_geolocation') }}
),
customer_orders as (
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
    from customers c
    join orders o on o.customer_id = c.customer_id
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
    {{ dbt_utils.generate_surrogate_key(['co.customer_unique_id']) }} as customer_key,
    co.customer_unique_id,
    co.zip_code_prefix,
    co.city,
    co.state,
    geo.latitude,
    geo.longitude,
    s.first_order_at,
    s.last_order_at,
    s.total_orders,
    s.total_orders > 1 as is_repeat_customer
from customer_orders co
join stats s on s.customer_unique_id = co.customer_unique_id
left join geo on geo.zip_code_prefix = co.zip_code_prefix
where co.rn = 1
