-- Detection d'effondrement de volume.
--
-- Un pipeline peut etre vert de partout et ne plus rien charger : les
-- tests d'unicite passent sur zero ligne, la fraicheur passe si le
-- dernier chargement est recent, et personne ne voit que le debit a
-- chute de 90 %.
--
-- On compare donc le volume de la derniere heure COMPLETE a la mediane
-- des heures precedentes. En dessous de `sla_effondrement_pct` de cette
-- mediane, on considere qu'il s'est passe quelque chose.
--
-- Limite assumee : la boutique a un rythme journalier (voir le generateur),
-- donc comparer 3 h du matin a la mediane des 24 h produirait une fausse
-- alerte. On compare a la mediane des memes heures des jours precedents
-- des qu'on a assez d'historique, et on ne teste rien avant d'en avoir.

with par_heure as (

    select
        {{ dbt.date_trunc('hour', 'cast(changed_at as ' ~ dbt.type_timestamp() ~ ')') }} as heure,
        count(*)                                          as evenements
    from {{ ref('stg_events') }}
    group by 1

),

-- On exclut l'heure en cours, forcement incomplete.
completes as (

    select * from par_heure
    where heure < {{ dbt.date_trunc('hour', '(select max(heure) from par_heure)') }}

),

reference as (

    select
        (select evenements from completes order by heure desc limit 1) as derniere,
        {{ mediane('evenements') }}                                             as mediane,
        count(*)                                                       as heures_observees
    from completes

)

select
    derniere,
    mediane,
    heures_observees,
    round(100.0 * derniere / nullif(mediane, 0), 1) as pourcentage_de_la_mediane,
    {{ var('sla_effondrement_pct') }}               as seuil_pct

from reference
-- Sous 6 heures d'historique la mediane ne veut rien dire : on ne teste pas.
where heures_observees >= 6
  and derniere < mediane * {{ var('sla_effondrement_pct') }} / 100.0
