-- The source misspells "length" in two column names; the typo stops here.

with source as (

    select
        *,
        row_number() over (partition by product_id order by _loaded_at desc) as delivery_rank
    from {{ source('raw', 'olist_products') }}

)

select
    product_id,
    product_category_name as category_name_pt,
    product_name_lenght::integer as name_length,
    product_description_lenght::integer as description_length,
    product_photos_qty::integer as photos_qty,
    product_weight_g::integer as weight_g,
    product_length_cm::integer as length_cm,
    product_height_cm::integer as height_cm,
    product_width_cm::integer as width_cm
from source
where delivery_rank = 1
