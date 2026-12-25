with issues as (

    select * from {{ ref('dq_order_issues') }}

),

orders as (

    select count(*) as total_orders from {{ ref('fct_orders') }}

)

select
    i.issue_type,
    count(*) as affected,
    round(100.0 * count(*) / o.total_orders, 3) as pct_of_orders,
    min(i.issue_date) as first_seen,
    max(i.issue_date) as last_seen
from issues as i
cross join orders as o
group by i.issue_type, o.total_orders
