-- Every customer must have exactly ONE current address version
select customer_unique_id, count(*) as current_rows
from {{ ref('dim_customer_scd2') }}
where is_current
group by customer_unique_id
having count(*) <> 1
