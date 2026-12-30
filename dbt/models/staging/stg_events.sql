-- Point d'entree unique dans les donnees brutes.
--
-- Trois responsabilites, et seulement trois :
--   1. dedoublonner par event_id (la chaine est en au-moins-une-fois)
--   2. typer ce qui doit l'etre
--   3. s'arreter avant le bord du flux
--
-- Le troisieme point n'etait pas prevu. Le premier `dbt build` a signale
-- 8 commandes dont le montant ne correspondait pas a leurs lignes, et
-- 2 lignes rattachees a une commande inexistante - toutes datees des
-- dernieres secondes chargees.
--
-- La cause n'est pas un bug de transformation : la boutique ecrit une
-- commande, ses lignes, puis son montant total. Le CDC capte chaque
-- ecriture separement. Couper le flux a un instant arbitraire revient donc
-- a regarder une transaction a moitie faite.
--
-- Premiere reponse : ne transformer que les evenements plus vieux que
-- `cutoff_lag_seconds`. Elle a tenu une semaine, puis a lache - une
-- coupure a 22:18:00.922 est tombee au milieu d'une transaction qui a
-- dure 33 millisecondes. Une marge de temps reduit la probabilite, elle
-- ne supprime pas la frontiere : il y en a toujours une, et elle peut
-- toujours tomber au mauvais endroit.
--
-- Reponse definitive : chaque evenement porte l'identifiant de sa
-- transaction. On s'arrete avant la DERNIERE transaction connue, qui est
-- la seule dont on ne peut pas affirmer qu'elle est complete. La coupure
-- n'est plus une horloge, c'est une frontiere de transaction.
--
-- Les deux gardes sont conservees. La marge de temps n'est plus
-- necessaire a la coherence, mais elle lisse le bord du flux et ne coute
-- que deux minutes de fraicheur sur les trente promises.
--
-- Voir docs/decisions.md et docs/incidents.md.
--
-- Aucune regle metier ici : si une regle change, on ne veut pas avoir a
-- retoucher la porte d'entree de tout le projet.

with bounds as (

    select
        {{ dbt.dateadd('second', -var('cutoff_lag_seconds'),
                       'max(cast(changed_at as ' ~ dbt.type_timestamp() ~ '))') }}
            as cutoff,
        -- La derniere transaction vue est peut-etre encore en cours
        -- d'arrivee : on s'arrete avant elle.
        max(tx_id)                                        as tx_ouverte
    from {{ source('raw', 'raw_events') }}

),

deduplicated as (

    select
        event_id,
        source_table,
        op,
        pk,
        before,
        after,
        cast(changed_at as {{ dbt.type_timestamp() }})  as changed_at,
        cast(ingested_at as {{ dbt.type_timestamp() }}) as ingested_at,
        row_number() over (
            partition by event_id
            order by loaded_at
        ) as occurrence

    -- jointure croisee plutot qu'une sous-requete scalaire : DuckDB
    -- n'accepte pas de referencer un CTE depuis cette position.
    from {{ source('raw', 'raw_events') }}, bounds
    where cast(changed_at as {{ dbt.type_timestamp() }}) <= bounds.cutoff
      -- Frontiere de transaction. `tx_id is null` couvre les evenements
      -- captes avant l'ajout de la colonne : ils sont anciens, donc
      -- complets.
      and (tx_id is null or tx_id < bounds.tx_ouverte)

)

select
    event_id,
    source_table,
    op,
    pk,
    before,
    after,
    changed_at,
    ingested_at

from deduplicated
where occurrence = 1
