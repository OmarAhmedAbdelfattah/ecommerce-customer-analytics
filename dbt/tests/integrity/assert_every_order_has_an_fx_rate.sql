-- USD values need a rate for every purchase day, weekends and holidays included.

select
    o.order_id,
    o.purchase_date
from {{ ref('fct_orders') }} as o
left join {{ ref('int_fx__daily_rates') }} as fx on o.purchase_date = fx.rate_date
where fx.usd_per_brl is null
