-- RFM on paying customers. 97% of customers order once, so frequency is scored on fixed order counts
-- instead of quintiles, which would put identical one-order customers into different scores.

with customers as (

    select * from {{ ref('dim_customers') }}
    where valid_orders > 0

),

scored as (

    select
        customer_unique_id,
        state,
        days_since_last_order as recency_days,
        valid_orders as frequency,
        total_paid_brl as monetary_brl,
        total_paid_usd as monetary_usd,
        ntile(5) over (order by days_since_last_order desc, customer_unique_id asc) as r_score,
        case
            when valid_orders >= 4 then 5
            when valid_orders = 3 then 4
            when valid_orders = 2 then 3
            else 1
        end as f_score,
        ntile(5) over (order by total_paid_brl, customer_unique_id) as m_score
    from customers

)

select
    *,
    r_score::text || f_score::text || m_score::text as rfm_code,
    case
        when r_score >= 4 and f_score >= 3 then 'champions'
        when f_score >= 3 then 'loyal'
        when r_score >= 4 and m_score >= 4 then 'new_high_value'
        when r_score >= 4 then 'new'
        when r_score <= 2 and m_score >= 4 then 'at_risk_high_value'
        when r_score <= 2 then 'hibernating'
        else 'needs_attention'
    end as segment
from scored
