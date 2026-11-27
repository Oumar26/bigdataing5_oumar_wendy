#!/usr/bin/env bash
# Bronze -> Silver avec dbt-duckdb, puis mesures de qualite.
# Usage (depuis la racine du repo) : bash src/dbt/run_dbt.sh
# Relancable : les fichiers Parquet de bronze/ et silver/ sont ecrases a chaque execution.
set -euo pipefail
cd "$(dirname "$0")/../.."

if [ -f .env ]; then
  set -a; source .env; set +a
fi
export S3_BUCKET="${S3_BUCKET:-$KUBERNETES_NAMESPACE}"
export S3_PREFIX="${S3_PREFIX:-bigdata_project}"
export DBT_PROFILES_DIR="$PWD/src/dbt"
TZ=Europe/Paris
export TZ

echo "[dbt] $(date '+%Y-%m-%d %H:%M:%S %Z') ns=$KUBERNETES_NAMESPACE bucket=$S3_BUCKET"
debut=$(date +%s)

# build = run + test dans l'ordre du DAG (bronze, tests bronze, silver, tests silver)
(cd src/dbt && dbt build)

duree=$(( $(date +%s) - debut ))
echo "$(date -Iseconds),dbt,duree_dbt_build,$duree,secondes,bronze + silver + tests" >> src/bench/measures.csv

python src/dbt/mesures_qualite.py
echo "[dbt] termine en ${duree}s"
