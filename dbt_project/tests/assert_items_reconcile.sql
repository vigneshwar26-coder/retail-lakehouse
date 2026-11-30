-- Reconciliation: item value in fact_orders must equal the sum of fact_order_items
with a as (select sum(items_value) as v from {{ ref('fact_orders') }}),
     b as (select sum(price)       as v from {{ ref('fact_order_items') }})
select a.v as orders_total, b.v as items_total
from a, b
where a.v <> b.v
