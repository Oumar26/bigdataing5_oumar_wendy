-- Bronze : copie fidele des CSV de raw/ en Parquet, sans aucune correction.
-- Toutes les colonnes restent en texte ; on ajoute seulement le nom du fichier source.
{{ config(location = s3_root() ~ '/bronze/dvf_lignes.parquet') }}

select
    * exclude (filename),
    regexp_extract(filename, '[^/]+$') as fichier_source
from {{ source('raw', 'dvf_csv') }}
