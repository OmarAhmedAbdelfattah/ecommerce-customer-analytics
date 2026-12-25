-- Every data quality issue found in the real Olist data, one row per affected entity.
-- Marts keep these rows; this model makes them visible and countable.

with orders as (

    select * from {{ ref('fct_orders') }}

)

select
    'order_without_payment' as issue_type,
    order_id as entity_key,
    purchase_date as issue_date
from orders
where not has_payment
union all
select
    'order_without_items' as issue_type,
    order_id as entity_key,
    purchase_date as issue_date
from orders
where item_count = 0 and counts_in_gmv
union all
select
    'delivered_without_delivery_date' as issue_type,
    order_id as entity_key,
    purchase_date as issue_date
from orders
where order_status = 'delivered' and delivered_to_customer_at is null
union all
select
    'delivery_date_on_undelivered_order' as issue_type,
    order_id as entity_key,
    purchase_date as issue_date
from orders
where order_status <> 'delivered' and delivered_to_customer_at is not null
union all
select
    'carrier_pickup_before_approval' as issue_type,
    order_id as entity_key,
    purchase_date as issue_date
from orders
where delivered_to_carrier_at < approved_at
union all
select
    'delivered_before_purchase' as issue_type,
    order_id as entity_key,
    purchase_date as issue_date
from orders
where delivered_to_customer_at < purchased_at
union all
select
    'review_before_purchase' as issue_type,
    r.review_id as entity_key,
    r.created_at::date as issue_date
from {{ ref('stg_olist__reviews') }} as r
inner join orders as o on r.order_id = o.order_id
where r.created_at::date < o.purchase_date
union all
select
    'payment_differs_from_items' as issue_type,
    order_id as entity_key,
    purchase_date as issue_date
from orders
where has_payment and item_count > 0 and not payment_matches_items
union all
select
    'zero_value_payment' as issue_type,
    p.order_id as entity_key,
    o.purchase_date as issue_date
from {{ ref('stg_olist__payments') }} as p
inner join orders as o on p.order_id = o.order_id
where p.payment_value_brl = 0
union all
select distinct
    'review_shared_across_orders' as issue_type,
    review_id as entity_key,
    created_at::date as issue_date
from {{ ref('stg_olist__reviews') }}
where is_shared_across_orders
union all
select
    'order_with_several_reviews' as issue_type,
    order_id as entity_key,
    null::date as issue_date
from {{ ref('int_orders__reviews') }}
where reviews_for_order > 1
union all
select
    'product_without_category' as issue_type,
    product_id as entity_key,
    null::date as issue_date
from {{ ref('stg_olist__products') }}
where category_name_pt is null
