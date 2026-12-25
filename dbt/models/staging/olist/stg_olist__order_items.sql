with source as (

    select
        *,
        row_number() over (partition by order_id, order_item_id order by _loaded_at desc) as delivery_rank
    from {{ source('raw', 'olist_order_items') }}

)

select
    order_id,
    order_item_id::integer as order_item_id,
    product_id,
    seller_id,
    shipping_limit_date::timestamp as shipping_limit_at,
    price::numeric(12, 2) as price_brl,
    freight_value::numeric(12, 2) as freight_brl,
    _loaded_at::timestamptz as loaded_at
from source
where delivery_rank = 1
