{{
    config(
        materialized='incremental',
        unique_key=['order_id', 'order_item_id'],
        incremental_strategy='delete+insert',
    )
}}

-- Watermark on the latest delivery of the item rows: a re-delivered items file moves it, so the
-- reloaded rows are processed again without a time-based lookback.

with items as (

    select * from {{ ref('stg_olist__order_items') }}
    {% if is_incremental() %}
        where loaded_at > (select max(t.loaded_at) from {{ this }} as t)
    {% endif %}

),

orders as (

    select * from {{ ref('stg_olist__orders') }}

),

fx as (

    select * from {{ ref('int_fx__daily_rates') }}

)

select
    i.order_id,
    i.order_item_id,
    i.product_id,
    i.seller_id,
    o.purchase_date,
    o.order_status,
    o.order_status not in ('canceled', 'unavailable') as counts_in_gmv,
    i.shipping_limit_at,
    i.price_brl,
    i.freight_brl,
    fx.usd_per_brl,
    round(i.price_brl * fx.usd_per_brl, 2) as price_usd,
    round(i.freight_brl * fx.usd_per_brl, 2) as freight_usd,
    i.loaded_at
from items as i
inner join orders as o on i.order_id = o.order_id
left join fx on o.purchase_date = fx.rate_date
