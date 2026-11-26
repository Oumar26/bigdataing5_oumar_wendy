#!/usr/bin/env bash
# Ingestion DVF geolocalise (Etalab, data.gouv.fr) vers la couche raw/ du S3 Onyxia.
# Etapes : telechargement des .csv.gz -> decompression -> taille + sha256 + nb lignes
#          -> controle 1-5 Mo -> upload dans s3://<bucket>/<prefix>/raw/ -> mesures.
# Relancable : chaque execution ecrase les fichiers de raw/ (memes noms de fichiers).
# Usage (depuis la racine du repo) : bash src/ingest/download_and_upload.sh
set -euo pipefail

# Se placer a la racine du repo (le script est dans src/ingest/)
cd "$(dirname "$0")/../.."

# Parametres : .env s'il existe, sinon valeurs par defaut
if [ -f .env ]; then
  set -a; source .env; set +a
fi
S3_BUCKET="${S3_BUCKET:-$KUBERNETES_NAMESPACE}"
S3_PREFIX="${S3_PREFIX:-bigdata_project}"
DVF_DEPARTEMENT="${DVF_DEPARTEMENT:-90}"
DVF_ANNEES="${DVF_ANNEES:-2022 2023 2024}"
S3_ENDPOINT="https://${AWS_S3_ENDPOINT}"
BASE_URL="https://files.data.gouv.fr/geo-dvf/latest/csv"
TMP_DIR="dvf_tmp"
RAW_URI="s3://${S3_BUCKET}/${S3_PREFIX}/raw"
MEASURES="src/bench/measures.csv"

# Bornes du sujet sur la taille brute totale (1 Mo = 1 048 576 o pour etre prudent)
MIN_OCTETS=1048576
MAX_OCTETS=5000000

mesure() {  # mesure <etape> <metrique> <valeur> <unite> <contexte>
  echo "$(date -Iseconds),$1,$2,$3,$4,$5" >> "$MEASURES"
}

echo "[ingest] $(date '+%Y-%m-%d %H:%M:%S %Z') ns=$KUBERNETES_NAMESPACE"
echo "[ingest] destination : $RAW_URI/"
debut=$(date +%s)

rm -rf "$TMP_DIR"
mkdir -p "$TMP_DIR"
MANIFEST="$TMP_DIR/manifest.csv"
echo "fichier,source_url,date_telechargement,taille_gz_octets,taille_csv_octets,nb_lignes,sha256" > "$MANIFEST"

total=0
for annee in $DVF_ANNEES; do
  url="$BASE_URL/$annee/departements/$DVF_DEPARTEMENT.csv.gz"
  nom="dvf_${DVF_DEPARTEMENT}_${annee}.csv"
  echo "[ingest] telechargement $url"
  curl -fsSL -o "$TMP_DIR/$nom.gz" "$url"
  gunzip -c "$TMP_DIR/$nom.gz" > "$TMP_DIR/$nom"

  taille_gz=$(stat -c %s "$TMP_DIR/$nom.gz")
  taille_csv=$(stat -c %s "$TMP_DIR/$nom")
  lignes=$(( $(wc -l < "$TMP_DIR/$nom") - 1 ))
  sha=$(sha256sum "$TMP_DIR/$nom" | cut -d' ' -f1)
  total=$(( total + taille_csv ))
  echo "[ingest] $nom : gz=$taille_gz o, csv=$taille_csv o, $lignes lignes, sha256=$sha"
  echo "$nom,$url,$(date -Iseconds),$taille_gz,$taille_csv,$lignes,$sha" >> "$MANIFEST"
done

echo "[ingest] taille totale des CSV decompresses : $total octets"
if [ "$total" -lt "$MIN_OCTETS" ] || [ "$total" -gt "$MAX_OCTETS" ]; then
  echo "[ingest] ERREUR : taille hors bornes 1-5 Mo, upload annule" >&2
  exit 1
fi

# Upload : un fichier par annee + le manifeste (sha256) pour tracer la provenance
for annee in $DVF_ANNEES; do
  nom="dvf_${DVF_DEPARTEMENT}_${annee}.csv"
  aws s3 cp "$TMP_DIR/$nom" "$RAW_URI/$nom" --endpoint-url "$S3_ENDPOINT" --only-show-errors
done
aws s3 cp "$MANIFEST" "$RAW_URI/manifest_sha256.csv" --endpoint-url "$S3_ENDPOINT" --only-show-errors

# Controle cote S3 : taille reellement stockee dans raw/
echo "[ingest] contenu de $RAW_URI/ :"
aws s3 ls "$RAW_URI/" --recursive --summarize --endpoint-url "$S3_ENDPOINT"
taille_s3=$(aws s3 ls "$RAW_URI/" --recursive --summarize --endpoint-url "$S3_ENDPOINT" \
  | grep "Total Size" | awk '{print $3}')

# Verification d'integrite : on relit un fichier depuis S3 et on compare le sha256
annee_test=$(echo $DVF_ANNEES | awk '{print $1}')
nom_test="dvf_${DVF_DEPARTEMENT}_${annee_test}.csv"
sha_local=$(sha256sum "$TMP_DIR/$nom_test" | cut -d' ' -f1)
sha_s3=$(aws s3 cp "$RAW_URI/$nom_test" - --endpoint-url "$S3_ENDPOINT" | sha256sum | cut -d' ' -f1)
if [ "$sha_local" = "$sha_s3" ]; then
  echo "[ingest] sha256 identique en local et sur S3 pour $nom_test"
else
  echo "[ingest] ERREUR : sha256 different pour $nom_test" >&2
  exit 1
fi

duree=$(( $(date +%s) - debut ))
mesure ingest taille_raw_s3_totale "$taille_s3" octets "raw/ sur S3 (3 CSV + manifeste)"
mesure ingest taille_csv_totale_upload "$total" octets "somme des 3 CSV envoyes dans raw/"
mesure ingest duree_ingest "$duree" secondes "telechargement + decompression + upload"
echo "[ingest] termine en ${duree}s"
