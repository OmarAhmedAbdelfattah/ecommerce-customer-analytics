-- A carried-forward rate older than five days means the API stopped returning data, not a weekend.

select
    rate_date,
    published_date
from {{ ref('int_fx__daily_rates') }}
where rate_date - published_date > 5
