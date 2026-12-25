with source as (

    select
        *,
        row_number() over (partition by seller_id order by _loaded_at desc) as delivery_rank
    from {{ source('raw', 'olist_sellers') }}

)

select
    seller_id,
    seller_zip_code_prefix as zip_code_prefix,
    seller_city as city,
    seller_state as state
from source
where delivery_rank = 1
