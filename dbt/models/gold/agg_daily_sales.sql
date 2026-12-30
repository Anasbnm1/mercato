-- Chiffre d'affaires par jour et par ville, hors commandes annulees.
-- La ville est celle du jour de la commande, pas celle d'aujourd'hui.
select
    order_date,
    city_at_order_time                        as city,
    count(*)                                  as orders,
    round(sum(total_amount), 2)               as revenue,
    round(avg(total_amount), 2)               as average_basket
from {{ ref('fct_orders') }}
where not is_cancelled
group by 1, 2
