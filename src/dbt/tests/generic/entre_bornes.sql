-- Test generique : la colonne doit etre comprise entre min_value et max_value (bornes incluses).
{% test entre_bornes(model, column_name, min_value, max_value) %}
select {{ column_name }}
from {{ model }}
where {{ column_name }} < {{ min_value }}
   or {{ column_name }} > {{ max_value }}
{% endtest %}
