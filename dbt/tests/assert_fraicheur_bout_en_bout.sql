{{ config(tags=['fraicheur']) }}

-- Etiquete `fraicheur` : exclu en integration continue.
--
-- L'echantillon fige date du jour ou il a ete extrait. Mesurer son age
-- par rapport a l'heure courante ne dit rien sur le pipeline, seulement
-- que le fichier est vieux - ce qui est sa nature.
--
-- Plutot que d'elargir le seuil jusqu'a rendre le test inoffensif, on
-- l'exclut explicitement et on le dit. Un test qu'on neutralise en
-- silence est un test auquel on ne croit plus.

-- La donnee la plus recente servie aux analystes a-t-elle moins de
-- `sla_fraicheur_minutes` ?
--
-- A ne pas confondre avec `dbt source freshness`, qui mesure la date du
-- dernier CHARGEMENT. Les deux peuvent diverger, et c'est tout l'interet :
--
--   flux arrete           -> source freshness rouge, ce test rouge
--   flux lent             -> source freshness verte, ce test rouge
--   rien a transformer    -> les deux verts (la boutique dort la nuit)
--
-- C'est la seconde ligne qui compte. Un pipeline qui tourne toutes les
-- dix minutes en ne livrant que des donnees d'il y a deux heures a l'air
-- parfaitement sain vu du dessus.
--
-- Le test renvoie une ligne quand la promesse est rompue : dbt echoue.

with derniere_donnee as (

    select max(last_changed_at) as plus_recent
    from {{ ref('fct_orders') }}

)

select
    plus_recent,
    {{ dbt.current_timestamp() }}                          as mesure_a,
    {{ dbt.datediff('plus_recent', dbt.current_timestamp(), 'second') }} / 60.0 as age_minutes,
    {{ var('sla_fraicheur_minutes') }}                     as seuil_minutes

from derniere_donnee
where plus_recent is null
   or {{ dbt.datediff('plus_recent', dbt.current_timestamp(), 'minute') }}
      > {{ var('sla_fraicheur_minutes') }}
