-- ECB publishes on business days only. Orders happen every day, so the last published rate is carried
-- forward over weekends and holidays. The spine is an integer series, independent of the session time zone.

with rates as (

    select * from {{ ref('stg_fx__rates') }}

),

bounds as (

    select
        min(rates.rate_date) as first_date,
        greatest(max(rates.rate_date), (select max(o.purchase_date) from {{ ref('stg_olist__orders') }} as o))
            as last_date
    from rates

),

days as (

    select bounds.first_date + n as rate_date
    from bounds
    cross join generate_series(0, bounds.last_date - bounds.first_date) as n

),

joined as (

    select
        days.rate_date,
        rates.usd_per_brl,
        rates.rate_date as published_date,
        count(rates.rate_date) over (order by days.rate_date) as rate_group
    from days
    left join rates on days.rate_date = rates.rate_date

)

select
    rate_date,
    first_value(usd_per_brl) over (partition by rate_group order by rate_date) as usd_per_brl,
    first_value(published_date) over (partition by rate_group order by rate_date) as published_date,
    published_date is null as is_carried_forward
from joined
