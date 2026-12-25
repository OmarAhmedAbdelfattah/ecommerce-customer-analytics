-- One row per order. GMV counts item price plus freight on orders that were not canceled or unavailable.

with orders as (

    select * from {{ ref('stg_olist__orders') }}

),

customers as (

    select * from {{ ref('stg_olist__customers') }}

),

items as (

    select * from {{ ref('int_orders__items') }}

),

payments as (

    select * from {{ ref('int_orders__payments') }}

),

reviews as (

    select * from {{ ref('int_orders__reviews') }}

),

fx as (

    select * from {{ ref('int_fx__daily_rates') }}

),

sequence as (

    select * from {{ ref('int_customers__order_sequence') }}

)

select
    o.order_id,
    o.customer_id,
    c.customer_unique_id,
    c.state as customer_state,
    o.order_status,
    o.purchased_at,
    o.purchase_date,
    date_trunc('month', o.purchase_date)::date as purchase_month,
    o.approved_at,
    o.delivered_to_carrier_at,
    o.delivered_to_customer_at,
    o.estimated_delivery_date,
    s.order_number as customer_order_number,
    s.order_number = 1 as is_first_order,
    o.order_status not in ('canceled', 'unavailable') as counts_in_gmv,
    coalesce(i.item_count, 0) as item_count,
    coalesce(i.distinct_sellers, 0) as distinct_sellers,
    coalesce(i.items_value_brl, 0) as items_value_brl,
    coalesce(i.freight_brl, 0) as freight_brl,
    coalesce(i.gross_value_brl, 0) as gross_value_brl,
    p.payment_value_brl,
    p.payment_count,
    p.main_payment_type,
    p.max_installments,
    coalesce(p.used_voucher, false) as used_voucher,
    fx.usd_per_brl,
    round(coalesce(i.gross_value_brl, 0) * fx.usd_per_brl, 2) as gross_value_usd,
    round(p.payment_value_brl * fx.usd_per_brl, 2) as payment_value_usd,
    o.delivered_to_customer_at is not null as is_delivered,
    o.delivered_to_customer_at::date - o.purchase_date as delivery_days,
    o.estimated_delivery_date - o.purchase_date as promised_days,
    o.delivered_to_customer_at::date - o.estimated_delivery_date as delay_days,
    o.delivered_to_customer_at::date <= o.estimated_delivery_date as is_on_time,
    r.review_score,
    r.review_id is not null as has_review,
    p.order_id is not null as has_payment,
    abs(coalesce(p.payment_value_brl, 0) - coalesce(i.gross_value_brl, 0)) <= {{ var('payment_tolerance_brl') }}
        as payment_matches_items,
    o.loaded_at
from orders as o
left join customers as c on o.customer_id = c.customer_id
left join items as i on o.order_id = i.order_id
left join payments as p on o.order_id = p.order_id
left join reviews as r on o.order_id = r.order_id
left join fx on o.purchase_date = fx.rate_date
left join sequence as s on o.order_id = s.order_id
