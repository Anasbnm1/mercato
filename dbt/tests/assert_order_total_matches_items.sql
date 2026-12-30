-- Test singulier : le montant d'une commande doit egaler la somme de ses
-- lignes. Tolerance d'un centime pour les arrondis.
--
-- Ce test attrape plusieurs defauts d'un coup : une ligne supprimee mais
-- toujours comptee, un doublon d'evenement mal dedoublonne, ou une version
-- de commande prise trop tot.

with per_order as (
    select order_id, round(sum(line_amount), 2) as items_total
    from {{ ref('silver_order_items') }}
    group by 1
)
select
    o.order_id,
    o.total_amount,
    p.items_total,
    abs(o.total_amount - p.items_total) as ecart
from {{ ref('silver_orders') }} o
join per_order p using (order_id)
where abs(o.total_amount - p.items_total) > 0.01
