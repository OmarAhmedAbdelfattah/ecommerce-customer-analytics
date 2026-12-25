-- Checked on the real data: no order is delivered or approved before it was purchased.

select
    order_id,
    purchased_at,
    approved_at,
    delivered_to_customer_at
from {{ ref('fct_orders') }}
where delivered_to_customer_at < purchased_at or approved_at < purchased_at
