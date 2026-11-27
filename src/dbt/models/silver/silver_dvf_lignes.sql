-- Silver 1 : lignes DVF typees, au grain d'origine (1 ligne = 1 disposition x 1 parcelle x 1 local).
-- Les lignes strictement identiques sont CONSERVEES : ce sont des lots identiques vendus ensemble
-- (ex. 13 maisons d'un lotissement), pas des erreurs. Les supprimer fausserait le nombre de logements.
{{ config(location = s3_root() ~ '/silver/dvf_lignes.parquet') }}

with typees as (
    select
        id_mutation,
        try_cast(date_mutation as date)                 as date_mutation,
        year(try_cast(date_mutation as date))           as annee,
        numero_disposition,
        nature_mutation,
        try_cast(valeur_fonciere as double)             as valeur_fonciere,
        code_postal,
        code_commune,
        nom_commune,
        ancien_code_commune,
        id_parcelle,
        try_cast(nombre_lots as integer)                as nombre_lots,
        type_local,
        try_cast(surface_reelle_bati as double)         as surface_reelle_bati,
        try_cast(nombre_pieces_principales as integer)  as nombre_pieces_principales,
        try_cast(surface_terrain as double)             as surface_terrain,
        try_cast(longitude as double)                   as longitude,
        try_cast(latitude as double)                    as latitude,
        fichier_source
    from {{ ref('bronze_dvf') }}
)

select * from typees
