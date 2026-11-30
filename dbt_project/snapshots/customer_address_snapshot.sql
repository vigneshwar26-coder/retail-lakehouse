{% snapshot customer_address_snapshot %}
{{
    config(
        target_schema='snapshots',
        unique_key='customer_unique_id',
        strategy='check',
        check_cols=['zip_code_prefix', 'city', 'state'],
        invalidate_hard_deletes=True
    )
}}
select customer_unique_id, zip_code_prefix, city, state
from {{ ref('int_customer_latest') }}
{% endsnapshot %}
