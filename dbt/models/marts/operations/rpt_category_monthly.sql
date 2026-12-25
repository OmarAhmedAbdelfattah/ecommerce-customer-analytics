select
    date_trunc('month', i.purchase_date)::date as purchase_month,
    p.category,
    count(distinct i.order_id) as orders,
    count(*) as items,
    sum(i.price_brl + i.freight_brl) as gmv_brl,
    sum(i.price_usd + i.freight_usd) as gmv_usd
from {{ ref('fct_order_items') }} as i
inner join {{ ref('dim_products') }} as p on i.product_id = p.product_id
where i.counts_in_gmv
group by 1, 2
