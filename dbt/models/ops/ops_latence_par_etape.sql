-- Ou le temps passe-t-il entre la boutique et l'entrepot ?
--
-- Chaque evenement porte quatre horodatages, poses par quatre composants
-- differents. Leurs ecarts decoupent la latence de bout en bout :
--
--   changed_at    la boutique ecrit             |
--   published_at  le publisher pousse vers Kafka| attente dans l'outbox
--   ingested_at   le consumer ecrit en bronze   | traversee de Kafka
--   loaded_at     Airflow charge dans l'entrepot| attente du prochain DAG
--
-- Sans ce decoupage, une alerte de fraicheur ne dit que "c'est lent".
-- Avec lui, elle dit quel maillon ralentit - et c'est la difference entre
-- une heure de recherche et une minute.

with horodatages as (

    select
        {{ dbt.date_trunc('hour', 'cast(changed_at as ' ~ dbt.type_timestamp() ~ ')') }} as heure,
        cast(changed_at   as {{ dbt.type_timestamp() }})                   as t_boutique,
        cast(published_at as {{ dbt.type_timestamp() }})                   as t_publication,
        cast(ingested_at  as {{ dbt.type_timestamp() }})                   as t_bronze,
        loaded_at                                         as t_entrepot
    from {{ source('raw', 'raw_events') }}

),

ecarts as (

    select
        heure,
        {{ dbt.datediff('t_boutique', 't_publication', 'millisecond') }} / 1000.0 as attente_outbox_s,
        {{ dbt.datediff('t_publication', 't_bronze', 'millisecond') }}      / 1000.0 as traversee_kafka_s,
        {{ dbt.datediff('t_bronze', 't_entrepot', 'millisecond') }}    / 1000.0 as attente_dag_s,
        {{ dbt.datediff('t_boutique', 't_entrepot', 'millisecond') }}    / 1000.0 as bout_en_bout_s
    from horodatages

)

select
    heure,
    count(*)                                   as evenements,
    round({{ mediane('attente_outbox_s') }},   2)       as outbox_median_s,
    round({{ mediane('traversee_kafka_s') }},  2)       as kafka_median_s,
    round({{ mediane('attente_dag_s') }},      2)       as dag_median_s,
    round({{ mediane('bout_en_bout_s') }},     2)       as total_median_s,
    round({{ centile('bout_en_bout_s', 0.95) }}, 2) as total_p95_s,
    round(max(bout_en_bout_s),        2)       as total_max_s

from ecarts
group by 1
order by 1 desc
