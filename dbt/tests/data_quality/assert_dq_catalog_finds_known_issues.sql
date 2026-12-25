-- The issues documented in docs/design_decisions.md must all be picked up by dq_order_issues once
-- the history is loaded; a missing type means a rule silently stopped matching.

with expected as (

    select issue_type
    from (
        values
        ('order_without_payment'),
        ('delivered_without_delivery_date'),
        ('carrier_pickup_before_approval'),
        ('payment_differs_from_items'),
        ('review_shared_across_orders'),
        ('order_with_several_reviews'),
        ('product_without_category'),
        ('review_before_purchase')
    ) as v (issue_type)

)

select e.issue_type
from expected as e
left join {{ ref('dq_issue_summary') }} as s on e.issue_type = s.issue_type
where s.issue_type is null
