with payments as (

    select * from {{ ref('stg_olist__payments') }}

),

ranked as (

    select
        *,
        row_number() over (partition by order_id order by payment_value_brl desc, payment_sequential asc) as value_rank
    from payments

)

select
    order_id,
    count(*) as payment_count,
    sum(payment_value_brl) as payment_value_brl,
    max(installments) as max_installments,
    max(case when value_rank = 1 then payment_type end) as main_payment_type,
    bool_or(payment_type = 'voucher') as used_voucher
from ranked
group by order_id
