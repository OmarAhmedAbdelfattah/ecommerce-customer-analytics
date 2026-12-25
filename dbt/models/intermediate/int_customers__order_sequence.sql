-- Olist issues a new customer_id for every order; the person is customer_unique_id.

select
    c.customer_unique_id,
    o.order_id,
    o.purchased_at,
    o.purchase_date,
    o.order_status,
    row_number() over (partition by c.customer_unique_id order by o.purchased_at, o.order_id) as order_number,
    lag(o.purchase_date) over (partition by c.customer_unique_id order by o.purchased_at, o.order_id)
        as previous_purchase_date
from {{ ref('stg_olist__orders') }} as o
inner join {{ ref('stg_olist__customers') }} as c on o.customer_id = c.customer_id
