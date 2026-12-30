-- Ou en sont les commandes, et combien se perdent en route.
with totals as (
    select
        order_date,
        count(*)                                                as orders,
        count(*) filter (where status = 'pending')              as pending,
        count(*) filter (where status = 'paid')                 as paid,
        count(*) filter (where status = 'shipped')              as shipped,
        count(*) filter (where status = 'delivered')            as delivered,
        count(*) filter (where status = 'cancelled')            as cancelled
    from {{ ref('fct_orders') }}
    group by 1
)
select
    *,
    round(100.0 * cancelled / nullif(orders, 0), 2) as cancellation_rate
from totals
