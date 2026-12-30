{#
  Portabilite DuckDB <-> BigQuery.

  Le projet se developpe sur DuckDB et se deploie sur BigQuery. Les deux
  parlent du SQL analytique standard a 90 %, et different exactement la ou
  ca fait mal : extraction JSON, calculs de dates, agregats statistiques.

  Trois facons de traiter ca :

    1. ecrire deux fois chaque modele        -> ils divergeront
    2. s'aligner sur le plus pauvre des deux -> on perd des deux cotes
    3. nommer les differences une fois       -> ce qui suit

  dbt fournit deja des macros inter-bases pour les cas courants
  (`dbt.datediff`, `dbt.date_trunc`, `dbt.dateadd`, `dbt.hash`,
  `dbt.type_string`...). On les utilise telles quelles plutot que de les
  reecrire : du code qu'on n'ecrit pas est du code qu'on ne maintient pas.

  Ce fichier ne couvre que ce que dbt ne fournit pas.
#}


{# --- Extraction d'un champ JSON -------------------------------------- #}
{#
  Les colonnes `before` et `after` sont du JSON stocke en texte. C'est un
  choix de la couche bronze : on garde la ligne telle que la boutique
  l'a ecrite, sans supposer de son schema.
#}
{% macro json_champ(colonne, chemin) %}
  {{ return(adapter.dispatch('json_champ', 'mercato')(colonne, chemin)) }}
{% endmacro %}

{% macro default__json_champ(colonne, chemin) %}
    json_extract_string({{ colonne }}, '$.{{ chemin }}')
{% endmacro %}

{% macro bigquery__json_champ(colonne, chemin) %}
    json_value({{ colonne }}, '$.{{ chemin }}')
{% endmacro %}


{# --- Mediane ---------------------------------------------------------- #}
{#
  DuckDB calcule une mediane exacte. BigQuery ne propose pas d'agregat
  exact : `approx_quantiles` est approximatif par construction.

  C'est acceptable ICI parce que la mediane sert a surveiller des latences,
  pas a produire un chiffre metier : savoir si la chaine met 3 secondes ou
  3 minutes ne demande pas trois decimales. La difference est documentee
  plutot que cachee - un chiffre approximatif qu'on croit exact est pire
  qu'un chiffre approximatif qu'on sait tel.

  Si un jour une mediane devait servir a un calcul metier, il faudrait
  `percentile_cont` en fonction de fenetre, et payer le cout d'un tri.
#}
{% macro mediane(expression) %}
  {{ return(adapter.dispatch('mediane', 'mercato')(expression)) }}
{% endmacro %}

{% macro default__mediane(expression) %}
    median({{ expression }})
{% endmacro %}

{% macro bigquery__mediane(expression) %}
    approx_quantiles({{ expression }}, 2)[offset(1)]
{% endmacro %}


{# --- Centile ---------------------------------------------------------- #}
{% macro centile(expression, part) %}
  {{ return(adapter.dispatch('centile', 'mercato')(expression, part)) }}
{% endmacro %}

{% macro default__centile(expression, part) %}
    quantile_cont({{ expression }}, {{ part }})
{% endmacro %}

{% macro bigquery__centile(expression, part) %}
    approx_quantiles({{ expression }}, 100)[offset({{ (part * 100) | int }})]
{% endmacro %}


{# --- Type monetaire ---------------------------------------------------- #}
{#
  `decimal(12,2)` n'existe pas tel quel sur BigQuery, qui a NUMERIC
  (38 chiffres, 9 decimales). Jamais de flottant pour de l'argent : une
  addition de centimes en virgule flottante finit par ne plus tomber juste,
  et c'est le genre d'erreur qu'on decouvre en comptabilite.
#}
{% macro type_montant() %}
  {{ return(adapter.dispatch('type_montant', 'mercato')()) }}
{% endmacro %}

{% macro default__type_montant() %}decimal(12,2){% endmacro %}

{% macro bigquery__type_montant() %}numeric{% endmacro %}
