#!/usr/bin/env bash
# Silver -> Gold avec PySpark (spark-submit), dans le service Vscode-pyspark d'Onyxia.
# Usage (depuis la racine du repo) : bash src/spark/run_gold.sh
#   SPARK_MASTER=local[2] (defaut) | GARDER_UI=<secondes> pour garder la Spark UI ouverte a la fin
# Relancable : gold/prix_m2_annuel* et gold/evolution_2022_2024* sont ecrases a chaque execution.
set -euo pipefail
cd "$(dirname "$0")/../.."

if [ -f .env ]; then
  set -a; source .env; set +a
fi
export S3_BUCKET="${S3_BUCKET:-$KUBERNETES_NAMESPACE}"
export S3_PREFIX="${S3_PREFIX:-bigdata_project}"
export TZ=Europe/Paris
SPARK_MASTER="${SPARK_MASTER:-local[2]}"   # le pod est limite a 2 CPU

echo "[gold] $(date '+%Y-%m-%d %H:%M:%S %Z') ns=$KUBERNETES_NAMESPACE pod=$(hostname) master=$SPARK_MASTER"
spark-submit \
  --master "$SPARK_MASTER" \
  --driver-memory 1g \
  --conf spark.ui.port=4040 \
  src/spark/gold.py
