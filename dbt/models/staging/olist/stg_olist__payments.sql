with source as (

    select
        *,
        row_number() over (partition by order_id, payment_sequential order by _loaded_at desc) as delivery_rank
    from {{ source('raw', 'olist_order_payments') }}

)

select
    order_id,
    payment_sequential::integer as payment_sequential,
    payment_type,
    payment_installments::integer as installments,
    payment_value::numeric(12, 2) as payment_value_brl,
    _loaded_at::timestamptz as loaded_at
from source
where delivery_rank = 1
