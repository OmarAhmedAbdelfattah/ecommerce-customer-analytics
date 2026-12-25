-- A review id can belong to several orders (one survey answered for a multi-order purchase), so the
-- grain is review x order. The share flag lets marts avoid counting the same answer twice.

with source as (

    select
        *,
        row_number() over (partition by review_id, order_id order by _loaded_at desc) as delivery_rank
    from {{ source('raw', 'olist_order_reviews') }}

),

latest as (

    select * from source
    where delivery_rank = 1

)

select
    review_id,
    order_id,
    review_score::integer as review_score,
    review_comment_title as comment_title,
    review_comment_message as comment_message,
    review_creation_date::timestamp as created_at,
    review_answer_timestamp::timestamp as answered_at,
    count(*) over (partition by review_id) > 1 as is_shared_across_orders,
    _loaded_at::timestamptz as loaded_at
from latest
