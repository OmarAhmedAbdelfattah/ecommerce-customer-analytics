-- Item-level and order-level GMV must agree for every order.

with items as (

    select
        order_id,
        sum(price_brl + freight_brl) as gross_value_brl
    from {{ ref('fct_order_items') }}
    group by order_id

)

select
    o.order_id,
    o.gross_value_brl as order_value,
    i.gross_value_brl as items_value
from {{ ref('fct_orders') }} as o
left join items as i on o.order_id = i.order_id
where coalesce(i.gross_value_brl, 0) <> o.gross_value_brl
