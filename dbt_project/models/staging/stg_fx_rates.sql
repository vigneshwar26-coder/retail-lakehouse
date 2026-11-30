select
    rate_date,
    base_currency,
    quote_currency,
    rate
from {{ source('silver', 'fx_rates') }}
