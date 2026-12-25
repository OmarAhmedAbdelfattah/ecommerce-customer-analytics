-- Lifetime order counts in dim_customers add up to the orders in the fact.

select
    (select sum(orders) from {{ ref('dim_customers') }}) as customer_orders,
    (select count(*) from {{ ref('fct_orders') }}) as fact_orders
where (select sum(orders) from {{ ref('dim_customers') }}) <> (select count(*) from {{ ref('fct_orders') }})
