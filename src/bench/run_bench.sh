#!/usr/bin/env bash
# Mesures comparatives : bash src/bench/run_bench.sh  (RUNS=3, ECHELLES="1 10 100" par defaut)
# DuckDB puis Spark dans deux processus successifs : ensemble, ils depassent la limite memoire
# du pod (2 Go) -> OOMKilled constate le 02/12 a 14:20 ; puis Spark seul avec 900m + x100/200 partitions
# -> OOMKilled a 14:25 : driver ramene a 600m et test 200 partitions fait sur x10 (SP200_ECHELLE).
# Ecrase s3://<bucket>/<prefix>/bench/ (donnees synthetiques) ; ajoute des lignes a src/bench/*.csv.
set -euo pipefail
cd "$(dirname "$0")/../.."
if [ -f .env ]; then
  set -a; source .env; set +a
fi
export S3_BUCKET="${S3_BUCKET:-$KUBERNETES_NAMESPACE}" S3_PREFIX="${S3_PREFIX:-bigdata_project}" TZ=Europe/Paris
DEBUT=$(date -Iseconds)
echo "[bench] $(date '+%Y-%m-%d %H:%M:%S %Z') ns=$KUBERNETES_NAMESPACE pod=$(hostname)"
[ "${SANS_DUCKDB:-}" = 1 ] || MOTEUR=duckdb python src/bench/bench.py
MOTEUR=spark spark-submit --master "${SPARK_MASTER:-local[2]}" --driver-memory 600m src/bench/bench.py 2>&1 \
  | grep -E '^\[bench\]|Error|Exception' || true

# Tailles reelles sur S3 par couche (pour le rapport et la projection x100)
for c in raw bronze silver gold bench; do
  t=$(aws s3 ls "s3://$S3_BUCKET/$S3_PREFIX/$c/" --recursive --summarize | awk '/Total Size/ {print $3}')
  echo "[bench] taille $c/ : $t octets"
  echo "$(date -Iseconds),bench,taille_s3_$c,$t,octets,aws s3 ls --summarize" >> src/bench/measures.csv
done

# Resume de cette execution (medianes des runs)
duckdb -c "
  SELECT mesure, moteur, echelle, median(valeur) AS mediane_s, count(*) AS runs
  FROM read_csv('src/bench/bench_results.csv') WHERE date >= '$DEBUT'
  GROUP BY ALL ORDER BY mesure, echelle, moteur"
