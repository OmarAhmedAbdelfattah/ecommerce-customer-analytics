-- Monthly acquisition cohorts: share of each cohort that ordered again N months after the first order.

with sequence as (

    select
        s.customer_unique_id,
        date_trunc('month', s.purchase_date)::date as order_month
    from {{ ref('int_customers__order_sequence') }} as s
    where s.order_status not in ('canceled', 'unavailable')

),

cohorts as (

    select
        customer_unique_id,
        min(order_month) as cohort_month
    from sequence
    group by customer_unique_id

),

activity as (

    select distinct
        c.cohort_month,
        c.customer_unique_id,
        (
            extract(year from age(s.order_month, c.cohort_month)) * 12
            + extract(month from age(s.order_month, c.cohort_month))
        )::integer as months_since_first_order
    from sequence as s
    inner join cohorts as c on s.customer_unique_id = c.customer_unique_id

),

sizes as (

    select
        cohort_month,
        count(*) as cohort_size
    from cohorts
    group by cohort_month

)

select
    a.cohort_month,
    a.months_since_first_order,
    s.cohort_size,
    count(distinct a.customer_unique_id) as active_customers,
    round(100.0 * count(distinct a.customer_unique_id) / s.cohort_size, 2) as retention_pct
from activity as a
inner join sizes as s on a.cohort_month = s.cohort_month
group by a.cohort_month, a.months_since_first_order, s.cohort_size
