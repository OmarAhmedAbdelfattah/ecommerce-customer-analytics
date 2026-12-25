-- Olist timestamps are Sao Paulo local time without an offset; they are kept as timestamp, not timestamptz.

with source as (

    select
        *,
        row_number() over (partition by order_id order by _loaded_at desc) as delivery_rank
    from {{ source('raw', 'olist_orders') }}

)

select
    order_id,
    customer_id,
    order_status,
    order_purchase_timestamp::timestamp as purchased_at,
    order_purchase_timestamp::date as purchase_date,
    order_approved_at::timestamp as approved_at,
    order_delivered_carrier_date::timestamp as delivered_to_carrier_at,
    order_delivered_customer_date::timestamp as delivered_to_customer_at,
    order_estimated_delivery_date::date as estimated_delivery_date,
    _source_file as source_file,
    _loaded_at::timestamptz as loaded_at
from source
where delivery_rank = 1
