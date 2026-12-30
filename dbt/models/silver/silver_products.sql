-- Etat courant du catalogue.
--
-- Le prix d'un produit change au fil du temps. On ne l'historise pas ici,
-- parce que ce n'est pas necessaire : chaque ligne de commande porte le
-- prix applique au moment de l'achat. C'est un choix de modelisation de la
-- source qui evite une seconde dimension historisee.

with ranked as (

    select
        cast(pk as {{ dbt.type_bigint() }})                               as product_id,
        {{ json_champ('after', 'label') }}            as label,
        {{ json_champ('after', 'category') }}         as category,
        cast({{ json_champ('after', 'unit_price') }} as {{ type_montant() }}) as current_price,
        op,
        row_number() over (partition by pk order by event_id desc) as recency

    from {{ ref('stg_events') }}
    where source_table = 'products'

)

select product_id, label, category, current_price
from ranked
where recency = 1
  and op <> 'd'      -- produit retire du catalogue
