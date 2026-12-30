-- Historisation des clients (dimension a variation lente, type 2).
--
-- LE MODELE CENTRAL DU PROJET.
--
-- Un client commande en octobre depuis Agadir, demenage a Casablanca en
-- decembre. En janvier on demande le chiffre d'affaires d'Agadir en octobre.
-- Si on ne garde que l'etat actuel du client, la reponse est Casablanca,
-- et elle est fausse : la commande a bien ete livree a Agadir.
--
-- Ce modele conserve donc une ligne par VERSION du client, avec la periode
-- pendant laquelle elle etait vraie. Les faits s'y rattachent par leur date,
-- pas par la cle seule.

with changes as (

    select
        cast(pk as {{ dbt.type_bigint() }})                             as customer_id,
        {{ json_champ('after', 'full_name') }}      as full_name,
        {{ json_champ('after', 'email') }}          as email,
        {{ json_champ('after', 'city') }}           as city,
        {{ json_champ('after', 'address') }}        as address,
        changed_at                                     as valid_from,
        event_id

    from {{ ref('stg_events') }}
    where source_table = 'customers'
      and op in ('c', 'u')          -- une suppression serait traitee a part

),

-- Deux evenements consecutifs peuvent ne rien changer d'utile pour nous
-- (par exemple un simple updated_at). On ne cree une version que si un
-- attribut suivi bouge vraiment, sinon l'historique se remplit de bruit.
flagged as (

    select
        *,
        lag(city)    over (partition by customer_id order by event_id) as previous_city,
        lag(address) over (partition by customer_id order by event_id) as previous_address,
        lag(full_name) over (partition by customer_id order by event_id) as previous_name,
        lag(email)   over (partition by customer_id order by event_id) as previous_email

    from changes

),

meaningful as (

    select *
    from flagged
    where previous_city is null                  -- premiere version
       or city       is distinct from previous_city
       or address    is distinct from previous_address
       or full_name  is distinct from previous_name
       or email      is distinct from previous_email

),

versioned as (

    select
        customer_id,
        full_name,
        email,
        city,
        address,
        valid_from,
        lead(valid_from) over (
            partition by customer_id order by valid_from
        ) as next_valid_from,
        row_number() over (
            partition by customer_id order by valid_from
        ) as version

    from meaningful

)

select
    -- Cle de substitution : c'est elle que porteront les faits, pas le
    -- customer_id seul, qui ne designe pas une version.
    {{ dbt_utils_surrogate_key() }}                    as customer_version_key,
    customer_id,
    version,
    full_name,
    email,
    city,
    address,
    valid_from,
    coalesce(next_valid_from, timestamp '9999-12-31 00:00:00') as valid_to,
    next_valid_from is null                            as is_current

from versioned
