{{ config(materialized='incremental') }}

-- Une ligne par execution de dbt : l'etat du contrat de service a cet
-- instant, conserve.
--
-- Pourquoi garder l'historique plutot que mesurer a la demande : une
-- mesure instantanee dit si c'est casse maintenant. L'historique dit si
-- ca se degrade depuis trois jours - et c'est ce qui permet d'agir avant
-- la panne plutot qu'apres.
--
-- Materialisation incrementale : la table n'est jamais reconstruite, on
-- ajoute une ligne. C'est le seul modele du projet qui a une memoire.

with mesure as (

    select
        {{ dbt.current_timestamp() }}                          as mesure_a,
        (select count(*)             from {{ source('raw', 'raw_events') }}) as evenements_entrepot,
        (select count(*)             from {{ ref('stg_events') }})           as evenements_transformes,
        (select count(*)             from {{ ref('fct_orders') }})           as commandes_servies,
        (select max(last_changed_at) from {{ ref('fct_orders') }})           as donnee_la_plus_recente,
        (select round({{ mediane('total_median_s') }}, 2)
         from (select total_median_s from {{ ref('ops_latence_par_etape') }}
               order by heure desc limit 6))                   as latence_mediane_s

)

select
    mesure_a,
    evenements_entrepot,
    evenements_transformes,
    commandes_servies,
    donnee_la_plus_recente,
    {{ dbt.datediff('donnee_la_plus_recente', 'mesure_a', 'second') }} / 60.0 as fraicheur_minutes,
    latence_mediane_s,
    -- Le verdict, calcule ici une fois pour toutes plutot que reinterprete
    -- par chaque lecteur du tableau.
    {{ dbt.datediff('donnee_la_plus_recente', 'mesure_a', 'minute') }}
        <= {{ var('sla_fraicheur_minutes') }}                   as sla_respecte

from mesure

{% if is_incremental() %}
  -- Une seule mesure par minute : relancer dbt dix fois pour deboguer ne
  -- doit pas polluer l'historique.
  where not exists (
      select 1 from {{ this }}
      where mesure_a > {{ dbt.dateadd('minute', -1, dbt.current_timestamp()) }}
  )
{% endif %}
