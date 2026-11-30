-- SCD Type 2: one row per customer per address version.
select
    {{ dbt_utils.generate_surrogate_key(['customer_unique_id', 'dbt_valid_from']) }} as customer_version_key,
    {{ dbt_utils.generate_surrogate_key(['customer_unique_id']) }}                   as customer_key,
    customer_unique_id,
    zip_code_prefix,
    city,
    state,
    dbt_valid_from                                    as valid_from,
    coalesce(dbt_valid_to, timestamp '9999-12-31')    as valid_to,
    dbt_valid_to is null                              as is_current
from {{ ref('customer_address_snapshot') }}
