-- Test generique : la colonne doit avoir une seule valeur par groupe.
-- Renvoie les groupes en echec (un groupe = une ligne en echec).
{% test constante_par_groupe(model, column_name, group_by) %}
select
    {{ group_by }},
    count(distinct {{ column_name }}) as nb_valeurs_distinctes
from {{ model }}
group by {{ group_by }}
having count(distinct {{ column_name }}) > 1
{% endtest %}
