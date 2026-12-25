-- Seller scorecard: volume, delivery and reviews on the orders a seller took part in.

with seller_orders as (

    select
        seller_id,
        order_id,
        sum(price_brl + freight_brl) as gmv_brl,
        sum(price_usd + freight_usd) as gmv_usd
    from {{ ref('fct_order_items') }}
    where counts_in_gmv
    group by seller_id, order_id

)

select
    s.seller_id,
    d.state as seller_state,
    count(*) as orders,
    sum(s.gmv_brl) as gmv_brl,
    sum(s.gmv_usd) as gmv_usd,
    round(100.0 * count(*) filter (where o.is_on_time) / nullif(count(*) filter (where o.is_delivered), 0), 2)
        as on_time_pct,
    round(avg(o.review_score), 2) as avg_review_score,
    round(100.0 * count(*) filter (where o.review_score <= 2) / nullif(count(o.review_score), 0), 2)
        as negative_review_pct
from seller_orders as s
inner join {{ ref('fct_orders') }} as o on s.order_id = o.order_id
inner join {{ ref('dim_sellers') }} as d on s.seller_id = d.seller_id
group by s.seller_id, d.state
