-- Month-0 cohort sizes add up to the number of paying customers.

select
    (
        select sum(cohort_size) from {{ ref('rpt_cohort_retention') }}
        where months_since_first_order = 0
    ) as cohort_total,
    (
        select count(*) from {{ ref('dim_customers') }}
        where valid_orders > 0
    ) as paying_customers
where
    (
        select sum(cohort_size) from {{ ref('rpt_cohort_retention') }}
        where months_since_first_order = 0
    )
    <> (
        select count(*) from {{ ref('dim_customers') }}
        where valid_orders > 0
    )
