-- Promised vs actual delivery for delivered orders, by purchase month and customer state.

select
    purchase_month,
    customer_state,
    count(*) as delivered_orders,
    count(*) filter (where is_on_time) as on_time_orders,
    round(100.0 * count(*) filter (where is_on_time) / count(*), 2) as on_time_pct,
    round(avg(delivery_days), 2) as avg_delivery_days,
    round(avg(promised_days), 2) as avg_promised_days,
    round(avg(delay_days) filter (where not is_on_time), 2) as avg_days_late_when_late,
    round(avg(review_score), 2) as avg_review_score
from {{ ref('fct_orders') }}
where is_delivered and order_status = 'delivered'
group by purchase_month, customer_state
