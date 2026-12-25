with source as (

    select
        *,
        row_number() over (partition by customer_id order by _loaded_at desc) as delivery_rank
    from {{ source('raw', 'olist_customers') }}

)

select
    customer_id,
    customer_unique_id,
    customer_zip_code_prefix as zip_code_prefix,
    customer_city as city,
    customer_state as state,
    _loaded_at::timestamptz as loaded_at
from source
where delivery_rank = 1
