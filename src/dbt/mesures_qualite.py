"""Mesures de qualite apres dbt : compte les lignes/mutations a chaque etape et l'entonnoir
d'exclusion (motif_exclusion), puis les ajoute a src/bench/measures.csv.
Usage (depuis la racine du repo) : python src/dbt/mesures_qualite.py
"""
import os
from datetime import datetime

import duckdb

bucket = os.environ.get("S3_BUCKET") or os.environ["KUBERNETES_NAMESPACE"]
racine = f"s3://{bucket}/{os.environ.get('S3_PREFIX', 'bigdata_project')}"

con = duckdb.connect()
con.execute(f"""
    CREATE SECRET s3_onyxia (
        TYPE s3,
        KEY_ID '{os.environ['AWS_ACCESS_KEY_ID']}',
        SECRET '{os.environ['AWS_SECRET_ACCESS_KEY']}',
        SESSION_TOKEN '{os.environ.get('AWS_SESSION_TOKEN', '')}',
        ENDPOINT '{os.environ['AWS_S3_ENDPOINT']}',
        URL_STYLE 'path',
        REGION '{os.environ.get('AWS_DEFAULT_REGION', 'us-east-1')}'
    )
""")

bronze = f"read_parquet('{racine}/bronze/dvf_lignes.parquet')"
lignes = f"read_parquet('{racine}/silver/dvf_lignes.parquet')"
mutations = f"read_parquet('{racine}/silver/dvf_mutations.parquet')"

def compter(sql):
    return con.execute(sql).fetchone()[0]

mesures = []  # (metrique, valeur, unite, contexte)
mesures.append(("lignes_bronze", compter(f"select count(*) from {bronze}"), "lignes", "bronze = copie du brut"))
mesures.append(("lignes_identiques_en_trop", compter(f"select count(*) - (select count(*) from (select distinct * from {bronze})) from {bronze}"),
                 "lignes", "lignes strictement identiques (lots identiques, conserves)"))
mesures.append(("lignes_silver", compter(f"select count(*) from {lignes}"), "lignes", "lignes typees"))
mesures.append(("mutations_silver", compter(f"select count(*) from {mutations}"), "mutations", "une ligne par id_mutation"))

# Entonnoir : nombre de mutations par motif d'exclusion (toutes annees confondues)
for motif, n in con.execute(f"select motif_exclusion, count(*) from {mutations} group by 1 order by 1").fetchall():
    mesures.append((f"motif_{motif}", n, "mutations", "silver_mutations.motif_exclusion"))

# Mutations retenues par annee et type de logement
for annee, type_logement, n in con.execute(f"""
        select annee, type_logement, count(*) from {mutations}
        where est_retenue group by 1, 2 order by 1, 2""").fetchall():
    mesures.append((f"retenues_{annee}_{type_logement}", n, "mutations", "ventes utilisables pour le prix au m2"))

horodatage = datetime.now().astimezone().isoformat(timespec="seconds")
with open("src/bench/measures.csv", "a") as f:
    for metrique, valeur, unite, contexte in mesures:
        f.write(f"{horodatage},qualite,{metrique},{valeur},{unite},{contexte}\n")
        print(f"{metrique:35s} {valeur:>8} {unite}")
