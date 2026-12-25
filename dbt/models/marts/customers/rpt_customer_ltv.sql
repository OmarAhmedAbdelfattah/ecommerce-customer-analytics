-- Historical CLTV is what a customer has paid. The 12-month prediction is deliberately simple:
-- expected value = average order value x expected further orders in the next 12 months, learned from
-- customers who had 12 months to come back. One-order customers learn from the 12 months after a
-- first order; repeat customers from the 12 months after a second order. It ranks customers; it is
-- not a probabilistic model like BG/NBD.

with customers as (

    select * from {{ ref('dim_customers') }}
    where valid_orders > 0

),

sequence as (

    select * from {{ ref('int_customers__order_sequence') }}
    where order_status not in ('canceled', 'unavailable')

),

as_of as (

    select max(as_of_date) as as_of_date from customers

),

anchors as (

    -- anchor 1 = first order, anchor 2 = second order; only anchors with a full year after them
    select
        s.customer_unique_id,
        least(s.order_number, 2) as anchor,
        s.purchase_date as anchor_date
    from sequence as s
    cross join as_of as a
    where s.order_number <= 2 and s.purchase_date <= a.as_of_date - 365

),

further as (

    select
        an.anchor,
        an.customer_unique_id,
        count(s.order_id) filter (
            where s.order_number > an.anchor and s.purchase_date <= an.anchor_date + 365
        ) as further_orders_12m
    from anchors as an
    inner join sequence as s on an.customer_unique_id = s.customer_unique_id
    group by an.anchor, an.customer_unique_id

),

rates as (

    select
        anchor,
        avg(further_orders_12m) as expected_orders_12m,
        count(*) as training_customers
    from further
    group by anchor

)

select
    c.customer_unique_id,
    c.state,
    c.cohort_month,
    c.valid_orders,
    c.total_paid_brl as historical_cltv_brl,
    c.total_paid_usd as historical_cltv_usd,
    round(c.total_paid_brl / c.valid_orders, 2) as avg_order_value_brl,
    c.last_order_date - c.first_order_date as tenure_days,
    c.is_churned,
    round(r.expected_orders_12m, 4) as expected_orders_12m,
    round(c.total_paid_brl / c.valid_orders * r.expected_orders_12m, 2) as predicted_value_12m_brl,
    round(c.total_paid_usd / c.valid_orders * r.expected_orders_12m, 2) as predicted_value_12m_usd
from customers as c
left join rates as r on least(c.valid_orders, 2) = r.anchor
