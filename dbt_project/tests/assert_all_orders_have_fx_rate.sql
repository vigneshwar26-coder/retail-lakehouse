-- Every order must have been converted to USD (an FX rate must exist on or before its date)
select order_id, purchased_at
from {{ ref('fact_orders') }}
where order_value_usd is null
