select
    purchase_month,
    count(*) filter (where counts_in_gmv) as orders,
    count(distinct customer_unique_id) filter (where counts_in_gmv) as customers,
    count(distinct customer_unique_id) filter (where counts_in_gmv and is_first_order) as new_customers,
    sum(gross_value_brl) filter (where counts_in_gmv) as gmv_brl,
    sum(gross_value_usd) filter (where counts_in_gmv) as gmv_usd,
    round(avg(usd_per_brl), 4) as avg_usd_per_brl,
    round(sum(gross_value_brl) filter (where counts_in_gmv) / nullif(count(*) filter (where counts_in_gmv), 0), 2)
        as avg_order_value_brl,
    count(*) filter (where order_status in ('canceled', 'unavailable')) as canceled_or_unavailable
from {{ ref('fct_orders') }}
group by purchase_month
