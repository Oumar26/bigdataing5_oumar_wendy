#!/usr/bin/env bash
# Table Iceberg sur le gold (PyIceberg) : snapshots, ajout incremental, evolution de schema, time travel.
# Prerequis : le gold Parquet existe (bash src/spark/run_gold.sh ou bash k8s/run_job_gold.sh)
#             et pyiceberg est installe (pip install -r src/requirements.txt).
# Usage (depuis la racine du repo) : bash src/iceberg/run_iceberg.sh
set -euo pipefail
cd "$(dirname "$0")/../.."

if [ -f .env ]; then
  set -a; source .env; set +a
fi
export S3_BUCKET="${S3_BUCKET:-$KUBERNETES_NAMESPACE}"
export S3_PREFIX="${S3_PREFIX:-bigdata_project}"
export TZ=Europe/Paris

python src/iceberg/iceberg_gold.py
