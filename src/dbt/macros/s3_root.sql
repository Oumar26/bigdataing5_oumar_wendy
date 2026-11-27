-- Racine S3 du projet : s3://<bucket>/<prefix>, lue dans les variables d'env (exportees par run_dbt.sh)
{% macro s3_root() -%}
s3://{{ env_var('S3_BUCKET') }}/{{ env_var('S3_PREFIX', 'bigdata_project') }}
{%- endmacro %}
