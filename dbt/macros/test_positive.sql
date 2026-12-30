{# Test generique maison : une valeur ne doit pas etre negative.
   Ecrit a la main plutot qu'importe d'un paquet : une dependance de moins
   a installer, et le test tient en quatre lignes. #}
{% test non_negative(model, column_name) %}
select {{ column_name }}
from {{ model }}
where {{ column_name }} < 0
{% endtest %}
