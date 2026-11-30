-- Data-quality WARNING (not a failure): delivered orders should have a delivery date
{{ config(severity='warn') }}
select order_id
from {{ ref('fact_orders') }}
where order_status = 'delivered' and delivered_at is null
