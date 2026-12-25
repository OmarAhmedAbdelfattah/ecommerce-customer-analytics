-- Average review score and share of 1-2 star reviews per value of each candidate driver.

with main_category as (

    -- an order's category is the category of its most expensive item
    select distinct on (i.order_id)
        i.order_id,
        d.category
    from {{ ref('fct_order_items') }} as i
    inner join {{ ref('dim_products') }} as d on i.product_id = d.product_id
    order by i.order_id asc, i.price_brl desc

),

reviewed as (

    select
        o.*,
        c.category
    from {{ ref('fct_orders') }} as o
    left join main_category as c on o.order_id = c.order_id
    where o.has_review

),

drivers as (

    select
        'delivery' as driver,
        case
            when not is_delivered then '5 not delivered'
            when is_on_time then '1 on time'
            when delay_days <= 3 then '2 1-3 days late'
            when delay_days <= 7 then '3 4-7 days late'
            else '4 8+ days late'
        end as bucket,
        review_score
    from reviewed
    union all
    select
        'items_in_order' as driver,
        case when item_count >= 3 then '3+' else item_count::text end as bucket,
        review_score
    from reviewed
    union all
    select
        'freight_share' as driver,
        case
            when gross_value_brl = 0 then 'n/a'
            when freight_brl / gross_value_brl < 0.1 then '1 <10%'
            when freight_brl / gross_value_brl < 0.2 then '2 10-20%'
            when freight_brl / gross_value_brl < 0.3 then '3 20-30%'
            else '4 30%+'
        end as bucket,
        review_score
    from reviewed
    union all
    select
        'sellers_in_order' as driver,
        case when distinct_sellers >= 2 then '2+' else distinct_sellers::text end as bucket,
        review_score
    from reviewed
    union all
    select
        'category' as driver,
        coalesce(category, 'unknown') as bucket,
        review_score
    from reviewed

)

select
    driver,
    bucket,
    count(*) as reviewed_orders,
    round(avg(review_score), 3) as avg_review_score,
    round(100.0 * count(*) filter (where review_score <= 2) / count(*), 2) as negative_review_pct
from drivers
group by driver, bucket
