#!/usr/bin/env bash
# Lance le Job Kubernetes "dvf-gold" (k8s/job-gold.yaml) et affiche ses logs.
# Usage (depuis la racine du repo, dans le service Vscode-pyspark) : bash k8s/run_job_gold.sh
# Relancable : l'ancien Job et l'ancien Secret sont remplaces a chaque execution.
set -euo pipefail
cd "$(dirname "$0")/.."

S3_BUCKET="${S3_BUCKET:-$KUBERNETES_NAMESPACE}"
S3_PREFIX="${S3_PREFIX:-bigdata_project}"
echo "[k8s] $(TZ=Europe/Paris date '+%Y-%m-%d %H:%M:%S %Z') ns=$KUBERNETES_NAMESPACE bucket=$S3_BUCKET"

# 1) Secret avec les identifiants S3 temporaires du service (lus dans l'environnement, jamais ecrits sur disque)
kubectl create secret generic dvf-s3 \
  --from-literal=AWS_ACCESS_KEY_ID="$AWS_ACCESS_KEY_ID" \
  --from-literal=AWS_SECRET_ACCESS_KEY="$AWS_SECRET_ACCESS_KEY" \
  --from-literal=AWS_SESSION_TOKEN="${AWS_SESSION_TOKEN:-}" \
  --from-literal=AWS_S3_ENDPOINT="$AWS_S3_ENDPOINT" \
  --from-literal=AWS_DEFAULT_REGION="${AWS_DEFAULT_REGION:-us-east-1}" \
  --from-literal=S3_BUCKET="$S3_BUCKET" \
  --from-literal=S3_PREFIX="$S3_PREFIX" \
  --dry-run=client -o yaml | kubectl apply -f -

# 2) Job : on supprime l'execution precedente puis on relance
kubectl delete job dvf-gold --ignore-not-found
debut=$(date +%s)
kubectl apply -f k8s/job-gold.yaml

# 3) Suivi : pods du Job, attente de la fin, logs
kubectl wait --for=condition=Ready pod -l job-name=dvf-gold --timeout=180s || true
kubectl get pods -l app=dvf-pipeline -o wide
kubectl wait --for=condition=complete job/dvf-gold --timeout=600s
duree=$(( $(date +%s) - debut ))
kubectl get job dvf-gold
kubectl logs job/dvf-gold | grep -E '^\[(job|gold)\]'
echo "$(TZ=Europe/Paris date -Iseconds),k8s_job,duree_job_gold,$duree,secondes,Job Kubernetes dvf-gold (pod dedie, Spark local)" >> src/bench/measures.csv
echo "[k8s] Job termine en ${duree}s"
