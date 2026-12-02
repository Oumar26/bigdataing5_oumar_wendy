"""Mesures comparatives (sequence 6) : formats, moteurs, reglage Spark et passage a l'echelle x10 / x100.

Deux processus SEPARES (Spark et DuckDB ensemble depassent la limite memoire de 2 Go du pod : OOMKilled) :
    MOTEUR=duckdb python src/bench/bench.py        puis
    MOTEUR=spark  spark-submit ... src/bench/bench.py
  -> lances par : bash src/bench/run_bench.sh
Chaque mesure est repetee RUNS fois (mediane retenue). Resultats : src/bench/bench_results.csv
(une ligne par run) et resume dans src/bench/measures.csv.
Donnees synthetiques x10 / x100 ecrites dans s3://<bucket>/<prefix>/bench/ (ecrasees a chaque execution).
"""
import os
import statistics
import time
from datetime import datetime


BUCKET = os.environ.get("S3_BUCKET") or os.environ["KUBERNETES_NAMESPACE"]
PREFIX = os.environ.get("S3_PREFIX", "bigdata_project")
S3 = f"s3://{BUCKET}/{PREFIX}"          # DuckDB
S3A = f"s3a://{BUCKET}/{PREFIX}"        # Spark
RUNS = int(os.environ.get("RUNS", "3"))
ECHELLES = [int(x) for x in os.environ.get("ECHELLES", "1 10 100").split()]
MOTEUR = os.environ.get("MOTEUR", "duckdb")
RESULTS = "src/bench/bench_results.csv"
MEASURES = "src/bench/measures.csv"
SP200_ECHELLE = int(os.environ.get("SP200_ECHELLE", "10"))   # x100 + 200 partitions -> OOMKilled (pod 2 Go)


def ecrire_resultat(ligne):
    """Ecrit chaque mesure tout de suite : un OOMKilled ne fait pas perdre les mesures deja faites."""
    nouveau = not os.path.exists(RESULTS)
    with open(RESULTS, "a") as f:
        if nouveau:
            f.write("date,mesure,moteur,echelle,run,valeur\n")
        f.write(ligne + "\n")


def maintenant():
    return datetime.now().astimezone().isoformat(timespec="seconds")


def chrono(nom, moteur, echelle, fn):
    """Execute fn RUNS fois, enregistre chaque duree, renvoie la mediane (secondes)."""
    durees = []
    for run in range(1, RUNS + 1):
        t = time.perf_counter()
        fn()
        d = round(time.perf_counter() - t, 3)
        durees.append(d)
        ecrire_resultat(f"{maintenant()},{nom},{moteur},{echelle},{run},{d}")
    med = round(statistics.median(durees), 3)
    print(f"[bench] {nom:<28} {moteur:<14} x{echelle:<4} runs={durees} mediane={med}s", flush=True)
    return med


# ---------------------------------------------------------------- moteur (un seul par processus)
if MOTEUR == "spark":
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F
    t_spark = time.perf_counter()
    spark = (
        SparkSession.builder.appName("dvf-bench")
        .config("spark.hadoop.fs.s3a.endpoint", f"https://{os.environ['AWS_S3_ENDPOINT']}")
        .config("spark.hadoop.fs.s3a.access.key", os.environ["AWS_ACCESS_KEY_ID"])
        .config("spark.hadoop.fs.s3a.secret.key", os.environ["AWS_SECRET_ACCESS_KEY"])
        .config("spark.hadoop.fs.s3a.session.token", os.environ.get("AWS_SESSION_TOKEN", ""))
        .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider")
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    demarrage_spark = round(time.perf_counter() - t_spark, 3)
    ecrire_resultat(f"{maintenant()},demarrage_session,spark,1,1,{demarrage_spark}")
    version = f"Spark {spark.version} ({spark.sparkContext.master}) demarre en {demarrage_spark}s"
else:
    import duckdb
    con = duckdb.connect()
    con.execute("SET memory_limit = '400MB'")
    con.execute(f"""
        CREATE SECRET s3_onyxia (
            TYPE s3, KEY_ID '{os.environ['AWS_ACCESS_KEY_ID']}', SECRET '{os.environ['AWS_SECRET_ACCESS_KEY']}',
            SESSION_TOKEN '{os.environ.get('AWS_SESSION_TOKEN', '')}', ENDPOINT '{os.environ['AWS_S3_ENDPOINT']}',
            URL_STYLE 'path', REGION '{os.environ.get('AWS_DEFAULT_REGION', 'us-east-1')}')
    """)
    version = f"DuckDB {duckdb.__version__} (memory_limit 400MB)"
print(f"[bench] {datetime.now().astimezone():%Y-%m-%d %H:%M:%S %Z} ns={os.environ.get('KUBERNETES_NAMESPACE')} "
      f"moteur={MOTEUR} {version}, runs={RUNS}, echelles={ECHELLES}", flush=True)

# ---------------------------------------------------------------- 1) CSV brut vs Parquet bronze (meme contenu)
csv_raw = f"{S3}/raw/dvf_90_*.csv"
pq_bronze = f"{S3}/bronze/dvf_lignes.parquet"
q_fmt = "SELECT nom_commune, count(*), count(DISTINCT id_mutation) FROM {src} GROUP BY 1"
if MOTEUR == "duckdb":
    chrono("format_agregation", "duckdb_csv", 1,
           lambda: con.execute(q_fmt.format(src=f"read_csv('{csv_raw}', all_varchar=true)")).fetchall())
    chrono("format_agregation", "duckdb_parquet", 1,
           lambda: con.execute(q_fmt.format(src=f"read_parquet('{pq_bronze}')")).fetchall())
else:
    chrono("format_agregation", "spark_csv", 1,
           lambda: spark.read.option("header", True).csv(f"{S3A}/raw/dvf_90_*.csv")
           .groupBy("nom_commune").agg(F.count("*"), F.countDistinct("id_mutation")).collect())
    chrono("format_agregation", "spark_parquet", 1,
           lambda: spark.read.parquet(f"{S3A}/bronze/dvf_lignes.parquet")
           .groupBy("nom_commune").agg(F.count("*"), F.countDistinct("id_mutation")).collect())

# ---------------------------------------------------------------- 2) donnees synthetiques x10 / x100
# Replication du silver avec un bruit de +/-5 % sur le prix et de nouveaux identifiants (graine fixe).
for n in ([e for e in ECHELLES if e > 1] if MOTEUR == "duckdb" else []):
    con.execute("SELECT setseed(0.42)")
    t = time.perf_counter()
    con.execute(f"""
        COPY (
            SELECT m.* REPLACE (m.id_mutation || '_' || k AS id_mutation,
                                round(m.prix_m2 * (0.95 + 0.1 * random()), 2) AS prix_m2)
            FROM read_parquet('{S3}/silver/dvf_mutations.parquet') m, range({n}) r(k)
        ) TO '{S3}/bench/silver_x{n}.parquet' (FORMAT parquet)
    """)
    nb = con.execute(f"SELECT count(*) FROM read_parquet('{S3}/bench/silver_x{n}.parquet')").fetchall()[0][0]
    print(f"[bench] silver_x{n}.parquet : {nb} lignes generees en {round(time.perf_counter() - t, 1)}s", flush=True)

def source(n):
    return "silver/dvf_mutations.parquet" if n == 1 else f"bench/silver_x{n}.parquet"

# ---------------------------------------------------------------- 3) meme agregation gold, DuckDB vs Spark, x1/x10/x100
q_gold = """SELECT code_commune, type_logement, annee, count(*) AS n, quantile_cont(prix_m2, 0.5) AS med
            FROM read_parquet('{src}') WHERE est_retenue GROUP BY ALL"""
med = {}
if MOTEUR == "spark":
    spark.conf.set("spark.sql.shuffle.partitions", "8")
for n in ECHELLES:
    if MOTEUR == "duckdb":
        med[n] = chrono("mediane_commune_type_annee", "duckdb", n,
                        lambda: con.execute(q_gold.format(src=f"{S3}/{source(n)}")).fetchall())
    else:
        med[n] = chrono("mediane_commune_type_annee", "spark_sp8", n,
                        lambda: spark.read.parquet(f"{S3A}/{source(n)}").where("est_retenue")
                        .groupBy("code_commune", "type_logement", "annee")
                        .agg(F.count("*"), F.expr("percentile(prix_m2, 0.5)")).collect())

# ---------------------------------------------------------------- 4) reglage Spark : shuffle.partitions 200 (defaut) vs 8
n_max = SP200_ECHELLE
if MOTEUR == "spark":
    spark.conf.set("spark.sql.shuffle.partitions", "200")
    sp200 = chrono("mediane_commune_type_annee", "spark_sp200", n_max,
                   lambda: spark.read.parquet(f"{S3A}/{source(n_max)}").where("est_retenue")
                   .groupBy("code_commune", "type_logement", "annee")
                   .agg(F.count("*"), F.expr("percentile(prix_m2, 0.5)")).collect())

# ---------------------------------------------------------------- ecriture des resultats
with open(MEASURES, "a") as f:
    for n, v in med.items():
        f.write(f"{maintenant()},bench,mediane_{MOTEUR}_x{n},{v},secondes,mediane de {RUNS} runs (gold commune x type x annee)\n")
    if MOTEUR == "spark":
        f.write(f"{maintenant()},bench,spark_sp200_x{n_max},{sp200},secondes,shuffle.partitions=200 (defaut) vs 8 = {med[n_max]}\n")
        f.write(f"{maintenant()},bench,demarrage_session_spark,{demarrage_spark},secondes,getOrCreate local\n")
print(f"[bench] {MOTEUR} termine ; resultats ajoutes a {RESULTS}", flush=True)
if MOTEUR == "spark":
    spark.stop()
