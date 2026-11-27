-- Test singulier : le silver doit contenir exactement les memes mutations que le bronze
-- (on exclut par un motif, on ne supprime jamais silencieusement).
select id_mutation from {{ ref('bronze_dvf') }}
except
select id_mutation from {{ ref('silver_mutations') }}
