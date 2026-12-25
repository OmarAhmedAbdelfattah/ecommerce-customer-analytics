{{ config(severity='error', warn_if='>0', error_if='>500') }}

-- 249 orders in the snapshot were paid a different amount than items + freight (vouchers, interest on
-- installments). Tolerated as a warning, a jump fails the build.

select
    order_id,
    payment_value_brl,
    gross_value_brl
from {{ ref('fct_orders') }}
where has_payment and item_count > 0 and not payment_matches_items
