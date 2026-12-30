-- Etat courant de chaque commande.
--
-- Une commande apparait plusieurs fois dans le flux : creee, payee,
-- expediee, parfois annulee. On ne garde ici que sa derniere version
-- connue. L'historique complet reste disponible dans stg_events.

with ranked as (

    select
        cast(pk as {{ dbt.type_bigint() }})                                  as order_id,
        cast({{ json_champ('after', 'customer_id') }} as {{ dbt.type_bigint() }}) as customer_id,
        {{ json_champ('after', 'status') }}              as status,
        cast({{ json_champ('after', 'total_amount') }} as {{ type_montant() }}) as total_amount,
        cast({{ json_champ('after', 'ordered_at') }} as {{ dbt.type_timestamp() }})       as ordered_at,
        changed_at                                          as last_changed_at,
        op,
        row_number() over (
            partition by pk order by event_id desc
        ) as recency

    from {{ ref('stg_events') }}
    where source_table = 'orders'

)

select
    order_id,
    customer_id,
    status,
    total_amount,
    ordered_at,
    last_changed_at

from ranked
where recency = 1
  and op <> 'd'     -- une commande supprimee a la source disparait d'ici
