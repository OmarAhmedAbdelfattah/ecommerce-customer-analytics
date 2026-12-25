{{ config(severity='error', warn_if='>0', error_if='>5') }}

-- The snapshot has exactly one order with no payment record; more than a handful means a broken extract.

select
    order_id,
    order_status,
    purchase_date
from {{ ref('fct_orders') }}
where not has_payment
