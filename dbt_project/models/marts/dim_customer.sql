-- Current view of each customer (SCD Type 1). For history, use dim_customer_scd2.
select
    {{ dbt_utils.generate_surrogate_key(['c.customer_unique_id']) }} as customer_key,
    c.customer_unique_id,
    c.zip_code_prefix,
    c.city,
    c.state,
    g.latitude,
    g.longitude,
    c.first_order_at,
    c.last_order_at,
    c.total_orders,
    c.total_orders > 1 as is_repeat_customer
from {{ ref('int_customer_latest') }} c
left join {{ ref('stg_geolocation') }} g on g.zip_code_prefix = c.zip_code_prefix
