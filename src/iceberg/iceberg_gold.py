"""Table Iceberg sur la couche gold : snapshots, ajout incremental, evolution de schema, time travel.

Entree  : s3://<bucket>/<prefix>/gold/prix_m2_annuel/  (Parquet ecrit par src/spark/gold.py)
Sortie  : table Iceberg dvf.prix_m2_annuel dans s3://<bucket>/<prefix>/gold/iceberg/
Moteur  : PyIceberg (le runtime Iceberg pour Spark n'existe pas encore pour Spark 4.3, voir JOURNAL)
Verification : DuckDB relit la table Iceberg (autre moteur) et doit trouver les memes comptes.

Scenario (une execution = 4 snapshots) :
  snapshot 1   : chargement initial des annees 2022 et 2023 (append)
  snapshot 2   : ajout incremental de l'annee 2024 (append)
  evolution de schema : ajout de la colonne seuil_fiabilite
  snapshots 3-4 : reecriture avec la nouvelle colonne remplie (overwrite = delete + append)
Relancable : le dossier de la table est vide puis recree a chaque execution.
Usage (depuis la racine du repo) : bash src/iceberg/run_iceberg.sh
"""
import os
import time
from datetime import datetime

import duckdb
import pyarrow as pa
import pyarrow.compute as pc
from pyarrow import fs
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.types import IntegerType

BUCKET = os.environ.get("S3_BUCKET") or os.environ["KUBERNETES_NAMESPACE"]
PREFIX = os.environ.get("S3_PREFIX", "bigdata_project")
ENDPOINT = os.environ["AWS_S3_ENDPOINT"]
REGION = os.environ.get("AWS_DEFAULT_REGION", "us-east-1")
SEUIL = int(os.environ.get("SEUIL_VENTES", "10"))
GOLD = f"s3://{BUCKET}/{PREFIX}/gold/prix_m2_annuel"
WAREHOUSE = f"s3://{BUCKET}/{PREFIX}/gold/iceberg"
TABLE = "dvf.prix_m2_annuel"
MEASURES = "src/bench/measures.csv"


def mesure(metrique, valeur, unite, contexte):
    with open(MEASURES, "a") as f:
        f.write(f"{datetime.now().astimezone().isoformat(timespec='seconds')},iceberg,"
                f"{metrique},{valeur},{unite},{contexte}\n")


def comptes_par_annee(table_arrow):
    """Nombre de lignes par annee, trie : {2022: n, 2023: n, ...}"""
    res = table_arrow.group_by("annee").aggregate([("annee", "count")])
    return dict(sorted(zip(res["annee"].to_pylist(), res["annee_count"].to_pylist())))


t0 = time.time()
print(f"[iceberg] {datetime.now().astimezone():%Y-%m-%d %H:%M:%S %Z} ns={os.environ.get('KUBERNETES_NAMESPACE')}")

# 1) Lecture du gold Parquet avec DuckDB (identifiants S3 lus dans l'environnement)
con = duckdb.connect()
con.execute(f"""
    CREATE SECRET s3_onyxia (TYPE s3, KEY_ID '{os.environ['AWS_ACCESS_KEY_ID']}',
        SECRET '{os.environ['AWS_SECRET_ACCESS_KEY']}', SESSION_TOKEN '{os.environ.get('AWS_SESSION_TOKEN', '')}',
        ENDPOINT '{ENDPOINT}', URL_STYLE 'path', REGION '{REGION}')
""")
gold = con.sql(f"SELECT * FROM read_parquet('{GOLD}/*.parquet') ORDER BY niveau, code_zone, type_logement, annee").arrow()
if hasattr(gold, "read_all"):          # selon la version de DuckDB, .arrow() renvoie un lecteur
    gold = gold.read_all()
print(f"[iceberg] gold Parquet lu : {gold.num_rows} lignes, {gold.num_columns} colonnes")

# 2) Catalogue Iceberg : index local SQLite, donnees et metadonnees sur S3
s3_options = {
    "s3.endpoint": f"https://{ENDPOINT}",
    "s3.access-key-id": os.environ["AWS_ACCESS_KEY_ID"],
    "s3.secret-access-key": os.environ["AWS_SECRET_ACCESS_KEY"],
    "s3.session-token": os.environ.get("AWS_SESSION_TOKEN", ""),
    "s3.region": REGION,
    "s3.force-virtual-addressing": False,   # path-style, comme le reste du projet
}
catalog_db = "/tmp/dvf_iceberg_catalog.db"
if os.path.exists(catalog_db):
    os.remove(catalog_db)
catalog = SqlCatalog("dvf", uri=f"sqlite:///{catalog_db}", warehouse=WAREHOUSE, **s3_options)
catalog.create_namespace("dvf")

# Idempotence : on vide le dossier de la table avant de la recreer
s3fs = fs.S3FileSystem(endpoint_override=f"https://{ENDPOINT}", access_key=os.environ["AWS_ACCESS_KEY_ID"],
                       secret_key=os.environ["AWS_SECRET_ACCESS_KEY"],
                       session_token=os.environ.get("AWS_SESSION_TOKEN", ""), region=REGION)
emplacement = f"{WAREHOUSE}/dvf.db/prix_m2_annuel"
chemin = emplacement.replace("s3://", "")
if s3fs.get_file_info(chemin).type != fs.FileType.NotFound:
    s3fs.delete_dir(chemin)
table = catalog.create_table(TABLE, schema=gold.schema, location=emplacement)

# 3) Snapshot 1 : chargement initial (2022 et 2023)
initial = gold.filter(pc.is_in(gold["annee"], pa.array([2022, 2023], gold.schema.field("annee").type)))
table.append(initial)
snap1 = table.current_snapshot().snapshot_id

# 4) Snapshot 2 : ajout incremental de l'annee 2024
nouvelle_annee = gold.filter(pc.equal(gold["annee"], 2024))
table.append(nouvelle_annee)
snap2 = table.current_snapshot().snapshot_id

# 5) Evolution de schema : nouvelle colonne, puis overwrite qui la remplit (snapshots 3 et 4)
with table.update_schema() as maj:
    maj.add_column("seuil_fiabilite", IntegerType(), doc="nb minimal de ventes pour un resultat fiable")
avec_seuil = gold.append_column("seuil_fiabilite", pa.array([SEUIL] * gold.num_rows, pa.int32()))
table.overwrite(avec_seuil)
snap3 = table.current_snapshot().snapshot_id

# 6) Historique des snapshots
print("[iceberg] Snapshots de la table", TABLE)
for s in table.snapshots():
    nb_colonnes = len(table.schemas()[s.schema_id].fields)
    print(f"[iceberg]   {s.snapshot_id}  {datetime.fromtimestamp(s.timestamp_ms / 1000):%H:%M:%S}  "
          f"{s.summary.operation.value:9s}  lignes={s.summary.get('total-records')}  colonnes={nb_colonnes}")

# 7) Time travel : la table vue a chaque snapshot
for nom, sid in [("snapshot 1", snap1), ("snapshot 2", snap2), ("snapshot 4", snap3)]:
    vue = table.scan(snapshot_id=sid).to_arrow()
    print(f"[iceberg] time travel {nom} : {vue.num_rows} lignes, {vue.num_columns} colonnes, "
          f"par annee {comptes_par_annee(vue)}")
actuelle = table.scan().to_arrow()
identique = actuelle.drop_columns(["seuil_fiabilite"]).sort_by("code_zone").equals(gold.sort_by("code_zone"))
print(f"[iceberg] table actuelle identique au gold Parquet (hors nouvelle colonne) : {identique}")

# 8) Verification par un autre moteur : DuckDB lit la table Iceberg (snapshot courant et snapshot 1)
try:
    con.execute("INSTALL iceberg; LOAD iceberg;")
    meta = table.metadata_location
    n_duck = con.execute(f"SELECT count(*) FROM iceberg_scan('{meta}')").fetchone()[0]
    n_duck_v1 = con.execute(f"SELECT count(*) FROM iceberg_scan('{meta}', snapshot_from_id={snap1})").fetchone()[0]
    print(f"[iceberg] DuckDB iceberg_scan : {n_duck} lignes (actuel), {n_duck_v1} lignes (snapshot 1)")
except Exception as e:
    print(f"[iceberg] verification DuckDB impossible : {e}")

# 9) Mesures : fichiers de donnees et de metadonnees crees par Iceberg
fichiers = [f for f in s3fs.get_file_info(fs.FileSelector(chemin, recursive=True)) if f.type == fs.FileType.File]
donnees = [f for f in fichiers if "/data/" in f.path]
metadonnees = [f for f in fichiers if "/metadata/" in f.path]
duree = round(time.time() - t0, 1)
print(f"[iceberg] {len(donnees)} fichiers de donnees ({sum(f.size for f in donnees)} o), "
      f"{len(metadonnees)} fichiers de metadonnees ({sum(f.size for f in metadonnees)} o)")
print(f"[iceberg] metadonnees courantes : {table.metadata_location}")
mesure("snapshots", len(table.snapshots()), "snapshots", "append 2022-2023, append 2024, overwrite (delete + append) apres ajout de colonne")
mesure("fichiers_donnees", len(donnees), "fichiers", "dossier data/ de la table (snapshots conserves)")
mesure("taille_donnees", sum(f.size for f in donnees), "octets", "Parquet geres par Iceberg, tous snapshots conserves")
mesure("fichiers_metadonnees", len(metadonnees), "fichiers", "metadata.json, manifest lists, manifests")
mesure("taille_metadonnees", sum(f.size for f in metadonnees), "octets", "surcout des metadonnees Iceberg")
mesure("duree_iceberg", duree, "secondes", "creation + 4 snapshots + time travel + verification DuckDB")
print(f"[iceberg] termine en {duree}s")
