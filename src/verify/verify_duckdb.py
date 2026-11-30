"""Verification independante du resultat gold avec DuckDB.

Le resultat cle (prix median au m2 par zone x type x annee, et evolution 2022 -> 2024) est
recalcule DIRECTEMENT depuis les CSV bruts de raw/, avec un autre moteur (DuckDB au lieu de Spark)
et un code ecrit separement (SQL ci-dessous, sans reutiliser les modeles dbt ni le job Spark).
Puis on compare ligne a ligne avec gold/ (produit par dbt + Spark).

Usage (depuis la racine du repo) : python src/verify/verify_duckdb.py
Sortie : rapport a l'ecran, s3://<bucket>/<prefix>/verify/comparaison_gold_duckdb.csv,
         mesures dans src/bench/measures.csv ; code retour 1 si un ecart est detecte.
"""
import os
import sys
import time
from datetime import datetime

import duckdb

BUCKET = os.environ.get("S3_BUCKET") or os.environ["KUBERNETES_NAMESPACE"]
PREFIX = os.environ.get("S3_PREFIX", "bigdata_project")
ROOT = f"s3://{BUCKET}/{PREFIX}"
CODE_BELFORT = "90010"
PRIX_MIN, PRIX_MAX = 300, 8000          # memes bornes de plausibilite que la regle metier
SEUIL = 10
MEASURES = "src/bench/measures.csv"


def mesure(metrique, valeur, unite, contexte):
    with open(MEASURES, "a") as f:
        f.write(f"{datetime.now().astimezone().isoformat(timespec='seconds')},verify,"
                f"{metrique},{valeur},{unite},{contexte}\n")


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
print(f"[verify] {datetime.now().astimezone():%Y-%m-%d %H:%M:%S %Z} ns={os.environ.get('KUBERNETES_NAMESPACE')} "
      f"DuckDB {duckdb.__version__} source={ROOT}/raw/")
t0 = time.time()

# 1) Recalcul complet depuis raw/ : lignes -> ventes eligibles -> prix au m2
con.execute(f"""
CREATE TABLE ventes AS
WITH brut AS (
    SELECT * FROM read_csv('{ROOT}/raw/dvf_90_*.csv', all_varchar = true)
),
par_vente AS (                        -- une ligne par id_mutation
    SELECT
        id_mutation,
        any_value(year(try_cast(date_mutation AS DATE)))                     AS annee,
        bool_and(nature_mutation = 'Vente')                                  AS est_vente,
        count(DISTINCT valeur_fonciere)                                      AS n_valeurs,
        max(try_cast(valeur_fonciere AS DOUBLE))                             AS valeur,
        count(DISTINCT code_commune)                                         AS n_communes,
        any_value(code_commune)                                              AS code_commune,
        any_value(nom_commune)                                               AS nom_commune,
        count(*) FILTER (WHERE type_local IN ('Maison', 'Appartement'))      AS n_logements,
        count(*) FILTER (WHERE type_local LIKE 'Local%')                     AS n_locaux_pro,
        any_value(type_local) FILTER (WHERE type_local IN ('Maison', 'Appartement')) AS type_logement,
        sum(try_cast(surface_reelle_bati AS DOUBLE))
            FILTER (WHERE type_local IN ('Maison', 'Appartement'))           AS surface
    FROM brut
    GROUP BY id_mutation
)
SELECT annee, code_commune, nom_commune, type_logement,
       round(valeur / surface, 2) AS prix_m2
FROM par_vente
WHERE est_vente AND n_logements = 1 AND n_locaux_pro = 0
  AND n_valeurs = 1 AND n_communes = 1
  AND valeur > 0 AND surface > 0
  AND round(valeur / surface, 2) BETWEEN {PRIX_MIN} AND {PRIX_MAX}
""")
nb_ventes = con.execute("SELECT count(*) FROM ventes").fetchall()[0][0]
print(f"[verify] ventes retenues recalculees depuis raw/ : {nb_ventes}")

# 2) Medianes par zone x type x annee (quantile continu = meme interpolation que percentile de Spark)
con.execute(f"""
CREATE TABLE annuel_duckdb AS
WITH zones AS (
    SELECT 'departement' AS niveau, '90' AS code_zone, * FROM ventes
    UNION ALL
    SELECT 'agregat', CASE WHEN code_commune = '{CODE_BELFORT}' THEN 'BELFORT' ELSE 'HORS_BELFORT' END, * FROM ventes
    UNION ALL
    SELECT 'commune', code_commune, * FROM ventes
)
SELECT niveau, code_zone, type_logement, annee,
       count(*) AS nb_ventes,
       round(quantile_cont(prix_m2, 0.5), 0) AS prix_m2_median
FROM zones GROUP BY ALL
""")
duree = round(time.time() - t0, 2)

# 3) Comparaison ligne a ligne avec le gold de Spark
con.execute(f"""
CREATE TABLE comparaison AS
SELECT coalesce(g.niveau, d.niveau) AS niveau, coalesce(g.code_zone, d.code_zone) AS code_zone,
       coalesce(g.type_logement, d.type_logement) AS type_logement, coalesce(g.annee, d.annee) AS annee,
       g.nb_ventes AS nb_spark, d.nb_ventes AS nb_duckdb,
       g.prix_m2_median AS median_spark, d.prix_m2_median AS median_duckdb,
       abs(g.prix_m2_median - d.prix_m2_median) AS ecart_median,
       (g.nb_ventes IS NOT DISTINCT FROM d.nb_ventes
        AND g.prix_m2_median IS NOT DISTINCT FROM d.prix_m2_median) AS identique
FROM read_parquet('{ROOT}/gold/prix_m2_annuel/*.parquet') g
FULL OUTER JOIN annuel_duckdb d USING (niveau, code_zone, type_logement, annee)
""")
total, ok, ecart_max = con.execute(
    "SELECT count(*), count(*) FILTER (WHERE identique), coalesce(max(ecart_median), 0) FROM comparaison").fetchall()[0]
print(f"[verify] prix_m2_annuel : {ok}/{total} lignes identiques (nb ventes + mediane), ecart max {ecart_max} EUR/m2")
if ok < total:
    print("[verify] ECARTS :")
    con.sql("SELECT * FROM comparaison WHERE NOT identique ORDER BY niveau, code_zone LIMIT 20").show()

print("[verify] Resultat cle recalcule par DuckDB vs Spark (departement et agregats) :")
con.sql("""
    SELECT niveau, code_zone, type_logement, annee, nb_spark, nb_duckdb, median_spark, median_duckdb, identique
    FROM comparaison WHERE niveau <> 'commune' ORDER BY type_logement, code_zone, annee
""").show(max_rows=30)

# 4) Evolution 2022 -> 2024 recalculee et comparee
evo = con.execute(f"""
    WITH d AS (
        SELECT a.niveau, a.code_zone, a.type_logement,
               round(100 * (b.prix_m2_median / a.prix_m2_median - 1), 1) AS evol_duckdb
        FROM annuel_duckdb a JOIN annuel_duckdb b USING (niveau, code_zone, type_logement)
        WHERE a.annee = 2022 AND b.annee = 2024
    )
    SELECT count(*) AS n, count(*) FILTER (WHERE g.evol_pct IS NOT DISTINCT FROM d.evol_duckdb) AS identiques
    FROM read_parquet('{ROOT}/gold/evolution_2022_2024/*.parquet') g
    FULL OUTER JOIN d USING (niveau, code_zone, type_logement)
""").fetchall()[0]
print(f"[verify] evolution_2022_2024 : {evo[1]}/{evo[0]} evolutions identiques")

# 5) Trace sur S3 et mesures
con.execute(f"COPY comparaison TO '{ROOT}/verify/comparaison_gold_duckdb.csv' (HEADER)")
mesure("ventes_recalculees", nb_ventes, "mutations", "DuckDB depuis raw/")
mesure("lignes_identiques", f"{ok}/{total}", "lignes", "gold/prix_m2_annuel vs DuckDB")
mesure("evolutions_identiques", f"{evo[1]}/{evo[0]}", "lignes", "gold/evolution_2022_2024 vs DuckDB")
mesure("duree_duckdb_raw_vers_medianes", duree, "secondes", "lecture raw/ CSV -> medianes (meme calcul que dbt+Spark)")
print(f"[verify] recalcul DuckDB raw -> medianes en {duree}s ; comparaison ecrite dans {ROOT}/verify/")

valide = ok == total and evo[1] == evo[0]
print("[verify] VERIFICATION REUSSIE" if valide else "[verify] VERIFICATION EN ECHEC")
sys.exit(0 if valide else 1)
