-- Each monthly response starts on the last business day before the month when the 1st is not one,
-- so neighbouring months overlap; the latest load wins per date.

with responses as (

    select
        payload,
        _loaded_at::timestamptz as loaded_at
    from {{ source('raw', 'fx_rates') }}

),

rates as (

    select
        r.key::date as rate_date,
        (r.value ->> 'USD')::numeric(12, 6) as usd_per_brl,
        responses.payload ->> 'base' as base_currency,
        responses.loaded_at
    from responses
    cross join lateral jsonb_each(responses.payload -> 'rates') as r

)

select distinct on (rate_date)
    rate_date,
    base_currency,
    usd_per_brl,
    loaded_at
from rates
order by rate_date asc, loaded_at desc
