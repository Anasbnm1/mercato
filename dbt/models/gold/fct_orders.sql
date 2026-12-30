{{
  config(
    partition_by =
      {'field': 'order_date', 'data_type': 'date'}
      if target.type == 'bigquery' else none,
    cluster_by = ['city_at_order_time'] if target.type == 'bigquery' else none
  )
}}

-- Partitionnement et clustering : actifs sur BigQuery, ignores en local.
--
-- BigQuery facture les octets LUS. Une table de faits non partitionnee
-- fait payer l'integralite de l'historique a chaque question, meme
-- "le chiffre d'affaires d'hier". Partitionner par date de commande fait
-- tomber la facture d'un ou deux ordres de grandeur sur les requetes
-- datees, qui sont la quasi-totalite des requetes reelles.
--
-- Le clustering par ville aide les filtres geographiques sans rien
-- couter : c'est un tri a l'ecriture, pas une structure supplementaire.
--
-- DuckDB lit un fichier local : la question ne se pose pas, et le bloc
-- est simplement sans effet.

-- Faits : une ligne par commande, rattachee a la VERSION du client qui
-- etait vraie le jour de la commande.
--
-- La jointure ci-dessous est le coeur du projet. Comparer :
--
--   join dim_customer c on c.customer_id = o.customer_id            -- faux
--   join dim_customer c on c.customer_id = o.customer_id
--                      and o.ordered_at >= c.valid_from
--                      and o.ordered_at <  c.valid_to               -- juste
--
-- La premiere version donne l'adresse d'aujourd'hui. La seconde donne
-- l'adresse du jour de la commande. Sur un chiffre d'affaires par ville,
-- l'ecart entre les deux est l'erreur que personne ne voit passer.
-- L'analyse analyses/impact_historisation.sql le chiffre.

select
    o.order_id,
    o.customer_id,
    c.customer_version_key,
    c.city                                   as city_at_order_time,
    c.full_name                              as customer_name,
    o.status,
    o.total_amount,
    o.ordered_at,
    cast(o.ordered_at as date)               as order_date,
    o.status = 'cancelled'                   as is_cancelled,
    o.last_changed_at

from {{ ref('silver_orders') }} o
left join {{ ref('dim_customer') }} c
       on c.customer_id = o.customer_id
      and o.ordered_at >= c.valid_from
      and o.ordered_at <  c.valid_to
