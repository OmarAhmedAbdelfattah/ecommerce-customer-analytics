select
    order_id,
    count(*) as item_count,
    count(distinct product_id) as distinct_products,
    count(distinct seller_id) as distinct_sellers,
    sum(price_brl) as items_value_brl,
    sum(freight_brl) as freight_brl,
    sum(price_brl + freight_brl) as gross_value_brl
from {{ ref('stg_olist__order_items') }}
group by order_id
