-- Silver 2 : une ligne par mutation (id_mutation), avec la raison de son exclusion eventuelle.
-- Regle metier : on ne calcule un prix au m2 que pour une Vente contenant UN SEUL logement
-- (Maison ou Appartement), sans local professionnel. Les dependances (garage, cave) sont acceptees.
{{ config(location = s3_root() ~ '/silver/dvf_mutations.parquet') }}

with lignes as (
    select * from {{ ref('silver_dvf_lignes') }}
),

-- 1) Regroupement : la valeur fonciere est repetee sur chaque ligne, on la prend une seule fois
par_mutation as (
    select
        id_mutation,
        min(date_mutation)                                            as date_mutation,
        min(annee)                                                    as annee,
        min(nature_mutation)                                          as nature_mutation,
        max(valeur_fonciere)                                          as valeur_fonciere,
        count(distinct valeur_fonciere)                               as nb_valeurs_foncieres,
        min(code_commune)                                             as code_commune,
        min(nom_commune)                                              as nom_commune,
        count(distinct code_commune)                                  as nb_communes,
        count(*)                                                      as nb_lignes,
        count(*) filter (where type_local = 'Maison')                 as nb_maisons,
        count(*) filter (where type_local = 'Appartement')            as nb_appartements,
        count(*) filter (where type_local = 'Dépendance')             as nb_dependances,
        count(*) filter (where type_local like 'Local%')              as nb_locaux_pro,
        sum(surface_reelle_bati) filter (where type_local in ('Maison', 'Appartement')) as surface_logement,
        max(nombre_pieces_principales) filter (where type_local in ('Maison', 'Appartement')) as nb_pieces,
        avg(longitude)                                                as longitude,
        avg(latitude)                                                 as latitude
    from lignes
    group by id_mutation
),

-- 2) Type de logement et prix au m2
avec_prix as (
    select
        *,
        case
            when nb_maisons = 1 and nb_appartements = 0 then 'Maison'
            when nb_maisons = 0 and nb_appartements = 1 then 'Appartement'
        end                                                           as type_logement,
        round(valeur_fonciere / nullif(surface_logement, 0), 2)       as prix_m2
    from par_mutation
),

-- 3) Motif d'exclusion : le premier filtre qui ecarte la mutation (ordre = entonnoir du rapport)
avec_motif as (
    select
        *,
        case
            when nature_mutation <> 'Vente'                     then '1_pas_une_vente'
            when nb_maisons + nb_appartements = 0               then '2_aucun_logement'
            when nb_maisons + nb_appartements > 1               then '3_plusieurs_logements'
            when nb_locaux_pro > 0                              then '4_local_professionnel'
            when nb_valeurs_foncieres > 1 or nb_communes > 1    then '5_mutation_incoherente'
            when valeur_fonciere is null or valeur_fonciere <= 0 then '6_valeur_manquante'
            when surface_logement is null or surface_logement <= 0 then '7_surface_manquante'
            when prix_m2 < {{ var('prix_m2_min') }}
              or prix_m2 > {{ var('prix_m2_max') }}             then '8_prix_m2_aberrant'
            else 'retenue'
        end                                                           as motif_exclusion
    from avec_prix
)

select
    *,
    motif_exclusion = 'retenue' as est_retenue
from avec_motif
