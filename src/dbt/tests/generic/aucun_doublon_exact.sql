-- Test generique : aucune ligne ne doit apparaitre deux fois a l'identique.
-- GROUP BY ALL regroupe sur toutes les colonnes : renvoie un groupe par ligne dupliquee.
{% test aucun_doublon_exact(model) %}
select *, count(*) as nb_copies
from {{ model }}
group by all
having count(*) > 1
{% endtest %}
