-- One row per person (customer_unique_id). Location is taken from the latest order.

with orders as (

    select * from {{ ref('fct_orders') }}

),

as_of as (

    select max(purchase_date) as as_of_date from orders

),

latest_location as (

    select distinct on (o.customer_unique_id)
        o.customer_unique_id,
        c.zip_code_prefix,
        c.city,
        c.state
    from orders as o
    inner join {{ ref('stg_olist__customers') }} as c on o.customer_id = c.customer_id
    order by o.customer_unique_id asc, o.purchased_at desc

),

summary as (

    select
        customer_unique_id,
        min(purchase_date) as first_order_date,
        max(purchase_date) as last_order_date,
        count(*) as orders,
        count(*) filter (where counts_in_gmv) as valid_orders,
        count(*) filter (where is_delivered) as delivered_orders,
        coalesce(sum(payment_value_brl) filter (where counts_in_gmv), 0) as total_paid_brl,
        coalesce(sum(payment_value_usd) filter (where counts_in_gmv), 0) as total_paid_usd,
        avg(review_score) as avg_review_score
    from orders
    group by customer_unique_id

)

select
    s.customer_unique_id,
    l.zip_code_prefix,
    l.city,
    l.state,
    s.first_order_date,
    s.last_order_date,
    date_trunc('month', s.first_order_date)::date as cohort_month,
    s.orders,
    s.valid_orders,
    s.delivered_orders,
    s.orders > 1 as is_repeat_customer,
    s.total_paid_brl,
    s.total_paid_usd,
    round(s.avg_review_score, 2) as avg_review_score,
    a.as_of_date,
    a.as_of_date - s.last_order_date as days_since_last_order,
    a.as_of_date - s.last_order_date > {{ var('churn_days') }} as is_churned
from summary as s
inner join latest_location as l on s.customer_unique_id = l.customer_unique_id
cross join as_of as a
