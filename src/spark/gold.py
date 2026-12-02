"""Couche gold (PySpark) : prix median au m2 par zone, type de logement et annee.

Entree  : s3a://<bucket>/<prefix>/silver/dvf_mutations.parquet (une ligne par mutation, produit par dbt)
Sorties : s3a://<bucket>/<prefix>/gold/prix_m2_annuel/          (Parquet + copie CSV)
          s3a://<bucket>/<prefix>/gold/evolution_2022_2024/     (Parquet + copie CSV)
Les sorties sont ecrasees a chaque execution (idempotent).

Usage (depuis la racine du repo) : bash src/spark/run_gold.sh
"""
import os
import sys
import time
from datetime import datetime

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

BUCKET = os.environ.get("S3_BUCKET") or os.environ["KUBERNETES_NAMESPACE"]
PREFIX = os.environ.get("S3_PREFIX", "bigdata_project")
ROOT = f"s3a://{BUCKET}/{PREFIX}"
SEUIL = int(os.environ.get("SEUIL_VENTES", "10"))      # nb minimal de ventes pour un resultat fiable
CODE_BELFORT = "90010"                                  # code INSEE de la ville de Belfort
ANNEE_DEBUT, ANNEE_FIN = 2022, 2024
MEASURES = "src/bench/measures.csv"


def mesure(metrique, valeur, unite, contexte):
    with open(MEASURES, "a") as f:
        f.write(f"{datetime.now().astimezone().isoformat(timespec='seconds')},spark_gold,"
                f"{metrique},{valeur},{unite},{contexte}\n")


spark = (
    SparkSession.builder
    .appName("dvf-gold")
    # Acces S3 (identifiants temporaires Onyxia, lus dans l'environnement : jamais ecrits dans le code)
    .config("spark.hadoop.fs.s3a.endpoint", f"https://{os.environ['AWS_S3_ENDPOINT']}")
    .config("spark.hadoop.fs.s3a.access.key", os.environ["AWS_ACCESS_KEY_ID"])
    .config("spark.hadoop.fs.s3a.secret.key", os.environ["AWS_SECRET_ACCESS_KEY"])
    .config("spark.hadoop.fs.s3a.session.token", os.environ.get("AWS_SESSION_TOKEN", ""))
    .config("spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider")
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    # Petit volume : peu de partitions de shuffle (200 par defaut = 200 taches quasi vides)
    .config("spark.sql.shuffle.partitions", os.environ.get("SHUFFLE_PARTITIONS", "8"))
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")
print(f"[gold] Spark {spark.version} master={spark.sparkContext.master} "
      f"ui={spark.sparkContext.uiWebUrl} source={ROOT}/silver/")
t0 = time.time()

# 1) Lecture du silver : uniquement les ventes retenues par les regles de qualite (dbt)
mutations = spark.read.parquet(f"{ROOT}/silver/dvf_mutations.parquet")
ventes = (
    mutations.where(F.col("est_retenue"))
    .select("id_mutation", "annee", "code_commune", "nom_commune", "type_logement", "prix_m2")
    .cache()
)
ventes.createOrReplaceTempView("ventes")
nb_ventes = ventes.count()
print(f"[gold] {mutations.count()} mutations silver, {nb_ventes} ventes retenues")

# 2) Spark SQL : chaque vente est rattachee a 3 niveaux geographiques
#    (departement, Belfort / hors Belfort, commune) -> UNION ALL puis agregation commune
zones = spark.sql(f"""
    SELECT annee, type_logement, prix_m2,
           'departement' AS niveau, '90' AS code_zone, 'Territoire de Belfort' AS nom_zone
    FROM ventes
    UNION ALL
    SELECT annee, type_logement, prix_m2, 'agregat',
           IF(code_commune = '{CODE_BELFORT}', 'BELFORT', 'HORS_BELFORT'),
           IF(code_commune = '{CODE_BELFORT}', 'Belfort (ville)', 'Reste du departement')
    FROM ventes
    UNION ALL
    SELECT annee, type_logement, prix_m2, 'commune', code_commune, nom_commune
    FROM ventes
""")

# 3) DataFrame API : mediane exacte, quartiles, moyenne, intervalle de confiance de la mediane
#    IC95 approche de la mediane (encoches de McGill) : mediane +/- 1.57 * IQR / sqrt(n)
annuel = (
    zones.groupBy("niveau", "code_zone", "nom_zone", "type_logement", "annee")
    .agg(
        F.count("*").alias("nb_ventes"),
        F.expr("percentile(prix_m2, 0.5)").alias("prix_m2_median"),
        F.expr("percentile(prix_m2, 0.25)").alias("prix_m2_q1"),
        F.expr("percentile(prix_m2, 0.75)").alias("prix_m2_q3"),
        F.avg("prix_m2").alias("prix_m2_moyen"),
    )
    .withColumn("demi_ic95", 1.57 * (F.col("prix_m2_q3") - F.col("prix_m2_q1")) / F.sqrt("nb_ventes"))
    .withColumn("ic95_bas", F.col("prix_m2_median") - F.col("demi_ic95"))
    .withColumn("ic95_haut", F.col("prix_m2_median") + F.col("demi_ic95"))
    .withColumn("fiable", F.col("nb_ventes") >= SEUIL)
)

# 4) Fonction fenetre : evolution d'une annee sur l'autre pour une meme zone et un meme type
w = Window.partitionBy("niveau", "code_zone", "type_logement").orderBy("annee")
annuel = (
    annuel
    .withColumn("annee_prec", F.lag("annee").over(w))
    .withColumn("median_annee_prec", F.lag("prix_m2_median").over(w))
    .withColumn("evol_pct_vs_annee_prec",
                F.when(F.col("annee_prec") == F.col("annee") - 1,
                       100 * (F.col("prix_m2_median") / F.col("median_annee_prec") - 1)))
    .drop("demi_ic95", "annee_prec", "median_annee_prec")
)
for c in ["prix_m2_median", "prix_m2_q1", "prix_m2_q3", "prix_m2_moyen", "ic95_bas", "ic95_haut"]:
    annuel = annuel.withColumn(c, F.round(c, 0))
annuel = annuel.withColumn("evol_pct_vs_annee_prec", F.round("evol_pct_vs_annee_prec", 1)).cache()

# 5) Pivot debut/fin de periode : la reponse a la question de recherche
debut = annuel.where(F.col("annee") == ANNEE_DEBUT).select(
    "niveau", "code_zone", "nom_zone", "type_logement",
    F.col("nb_ventes").alias(f"nb_{ANNEE_DEBUT}"), F.col("prix_m2_median").alias(f"median_{ANNEE_DEBUT}"),
    F.col("ic95_bas").alias(f"ic95_bas_{ANNEE_DEBUT}"), F.col("ic95_haut").alias(f"ic95_haut_{ANNEE_DEBUT}"))
fin = annuel.where(F.col("annee") == ANNEE_FIN).select(
    "niveau", "code_zone", "type_logement",
    F.col("nb_ventes").alias(f"nb_{ANNEE_FIN}"), F.col("prix_m2_median").alias(f"median_{ANNEE_FIN}"),
    F.col("ic95_bas").alias(f"ic95_bas_{ANNEE_FIN}"), F.col("ic95_haut").alias(f"ic95_haut_{ANNEE_FIN}"))
evolution = (
    debut.join(fin, ["niveau", "code_zone", "type_logement"], "inner")
    .withColumn("evol_pct", F.round(100 * (F.col(f"median_{ANNEE_FIN}") / F.col(f"median_{ANNEE_DEBUT}") - 1), 1))
    .withColumn("fiable", (F.col(f"nb_{ANNEE_DEBUT}") >= SEUIL) & (F.col(f"nb_{ANNEE_FIN}") >= SEUIL))
    # Evolution significative si les IC95 des deux medianes ne se chevauchent pas
    .withColumn("evolution_significative",
                F.col("fiable") & ((F.col(f"ic95_bas_{ANNEE_FIN}") > F.col(f"ic95_haut_{ANNEE_DEBUT}"))
                                   | (F.col(f"ic95_haut_{ANNEE_FIN}") < F.col(f"ic95_bas_{ANNEE_DEBUT}"))))
)
# Classement des communes fiables par evolution (1 = plus forte hausse)
w_rang = Window.partitionBy("niveau", "type_logement", "fiable").orderBy(F.desc("evol_pct"))
evolution = evolution.withColumn(
    "rang_hausse", F.when((F.col("niveau") == "commune") & F.col("fiable"), F.rank().over(w_rang)))

# 6) Ecriture : Parquet (format analytique) + CSV (lecture humaine, verification)
for nom, df, tri in [
    ("prix_m2_annuel", annuel, ["niveau", "code_zone", "type_logement", "annee"]),
    ("evolution_2022_2024", evolution, ["niveau", "type_logement", "code_zone"]),
]:
    out = df.orderBy(*tri).coalesce(1)
    out.write.mode("overwrite").parquet(f"{ROOT}/gold/{nom}")
    out.write.mode("overwrite").option("header", True).csv(f"{ROOT}/gold/{nom}_csv")
    print(f"[gold] ecrit {ROOT}/gold/{nom} ({df.count()} lignes)")

duree = round(time.time() - t0, 1)

# 7) Apercu du resultat (pour la capture d'execution)
print("\n[gold] Evolution 2022 -> 2024, niveaux departement / agregat :")
evolution.where("niveau <> 'commune'").select(
    "nom_zone", "type_logement", f"nb_{ANNEE_DEBUT}", f"median_{ANNEE_DEBUT}", f"nb_{ANNEE_FIN}",
    f"median_{ANNEE_FIN}", "evol_pct", "evolution_significative").orderBy("type_logement", "nom_zone").show(truncate=False)
print("[gold] Communes fiables (>= %d ventes en %d et %d) :" % (SEUIL, ANNEE_DEBUT, ANNEE_FIN))
evolution.where("niveau = 'commune' AND fiable").select(
    "nom_zone", "type_logement", f"nb_{ANNEE_DEBUT}", f"median_{ANNEE_DEBUT}", f"nb_{ANNEE_FIN}",
    f"median_{ANNEE_FIN}", "evol_pct", "evolution_significative", "rang_hausse"
).orderBy("type_logement", "rang_hausse").show(30, truncate=False)

mesure("ventes_entree", nb_ventes, "mutations", "silver est_retenue")
mesure("lignes_prix_m2_annuel", annuel.count(), "lignes", "gold/prix_m2_annuel")
mesure("lignes_evolution", evolution.count(), "lignes", "gold/evolution_2022_2024")
mesure("communes_fiables", evolution.where("niveau = 'commune' AND fiable").count(), "zone x type",
       f">= {SEUIL} ventes en {ANNEE_DEBUT} et {ANNEE_FIN}")
mesure("duree_gold", duree, "secondes", f"lecture silver -> ecriture gold, master {spark.sparkContext.master}")
print(f"[gold] termine en {duree}s")

if os.environ.get("GARDER_UI"):   # laisse la Spark UI ouverte N secondes pour les captures
    print(f"[gold] Spark UI ouverte {os.environ['GARDER_UI']} s", flush=True); time.sleep(int(os.environ["GARDER_UI"]))
spark.stop()
sys.exit(0)
