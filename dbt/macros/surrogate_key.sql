{# Cle de substitution sans dependance externe : on evite d'installer un
   paquet entier pour une concatenation.

   `dbt.hash` est la version inter-bases : md5 sur DuckDB, md5 encode en
   hexadecimal sur BigQuery, ou md5() renvoie des octets bruts. Ecrire
   `md5(...)` directement aurait produit deux cles differentes selon
   l'entrepot - une cle de substitution qui change de forme selon
   l'environnement ne sert a rien. #}
{% macro dbt_utils_surrogate_key() %}
    {{ dbt.hash("cast(customer_id as " ~ dbt.type_string() ~ ") || '|' || cast(valid_from as " ~ dbt.type_string() ~ ")") }}
{% endmacro %}
