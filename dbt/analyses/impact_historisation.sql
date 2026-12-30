-- Combien l'historisation change-t-elle vraiment les chiffres ?
--
-- Compare, par ville, le chiffre d'affaires calcule avec la ville du jour
-- de la commande (juste) et avec la ville actuelle du client (faux mais
-- courant). L'ecart est l'erreur qu'on aurait publiee sans dimension
-- historisee.
--
-- A lancer avec : dbt compile puis executer le SQL, ou directement en SQL.

with correct as (
    select city_at_order_time as city,
           round(sum(total_amount), 2) as revenue
    from {{ ref('fct_orders') }}
    where not is_cancelled
    group by 1
),

naive as (
    select c.city,
           round(sum(o.total_amount), 2) as revenue
    from {{ ref('silver_orders') }} o
    join {{ ref('dim_customer') }} c
      on c.customer_id = o.customer_id
     and c.is_current               -- la version d'aujourd'hui, l'erreur
    where o.status <> 'cancelled'
    group by 1
)

select
    coalesce(correct.city, naive.city)                   as city,
    correct.revenue                                      as revenue_historise,
    naive.revenue                                        as revenue_naif,
    round(naive.revenue - correct.revenue, 2)            as ecart,
    round(100.0 * (naive.revenue - correct.revenue)
          / nullif(correct.revenue, 0), 2)               as ecart_pourcent
from correct
full outer join naive on correct.city = naive.city
order by abs(coalesce(naive.revenue, 0) - coalesce(correct.revenue, 0)) desc
