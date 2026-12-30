-- Etat courant des lignes de commande.
--
-- Les suppressions comptent : un client retire une ligne avant de payer.
-- On prend la derniere version de chaque ligne, puis on ecarte celles dont
-- la derniere version est une suppression. Oublier ce filtre gonflerait le
-- chiffre d'affaires de lignes qui n'existent plus.

with ranked as (

    select
        cast(pk as {{ dbt.type_bigint() }})                                   as order_item_id,
        cast({{ json_champ('after', 'order_id') }} as {{ dbt.type_bigint() }})   as order_id,
        cast({{ json_champ('after', 'product_id') }} as {{ dbt.type_bigint() }}) as product_id,
        cast({{ json_champ('after', 'quantity') }} as {{ dbt.type_int() }})  as quantity,
        cast({{ json_champ('after', 'unit_price') }} as {{ type_montant() }}) as unit_price,
        -- Pour une suppression, `after` est vide : on recupere les cles
        -- dans `before`, sinon on perd la ligne a ecarter.
        cast({{ json_champ('before', 'order_id') }} as {{ dbt.type_bigint() }})  as deleted_order_id,
        op,
        row_number() over (
            partition by pk order by event_id desc
        ) as recency

    from {{ ref('stg_events') }}
    where source_table = 'order_items'

)

select
    order_item_id,
    order_id,
    product_id,
    quantity,
    unit_price,
    round(quantity * unit_price, 2) as line_amount

from ranked
where recency = 1
  and op <> 'd'
