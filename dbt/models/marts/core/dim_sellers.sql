with items as (

    select * from {{ ref('fct_order_items') }}

),

sales as (

    select
        seller_id,
        min(purchase_date) as first_sale_date,
        max(purchase_date) as last_sale_date,
        count(distinct order_id) filter (where counts_in_gmv) as orders,
        coalesce(sum(price_brl + freight_brl) filter (where counts_in_gmv), 0) as gmv_brl
    from items
    group by seller_id

)

select
    s.seller_id,
    s.zip_code_prefix,
    s.city,
    s.state,
    sales.first_sale_date,
    sales.last_sale_date,
    coalesce(sales.orders, 0) as orders,
    coalesce(sales.gmv_brl, 0) as gmv_brl
from {{ ref('stg_olist__sellers') }} as s
left join sales on s.seller_id = sales.seller_id
