-- One review per order: the latest answer when a customer reviewed the same order more than once.

select distinct on (order_id)
    order_id,
    review_id,
    review_score,
    created_at as review_created_at,
    is_shared_across_orders,
    count(*) over (partition by order_id) as reviews_for_order
from {{ ref('stg_olist__reviews') }}
order by order_id asc, created_at desc, review_id asc
