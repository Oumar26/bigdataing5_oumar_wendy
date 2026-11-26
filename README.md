# bigdataing5_oumar_wendy

Pipeline Big Data sur Onyxia : prix immobiliers DVF du Territoire de Belfort (2022-2024).

## Auteurs
- NOM1 Prenom1
- NOM2 Prenom2

## Prerequis
- Compte sur l'instance Onyxia du cours (https://onyxia.adm.adaltas.cloud/) et service **Vscode-pyspark** lance.
- Outils fournis par l'image : Python 3.14, PySpark 4.3.0, DuckDB 2.0.1, aws CLI, kubectl.
- Dependances Python : `pip install -r src/requirements.txt` (dbt-core, dbt-duckdb).
- Identifiants S3 : injectes automatiquement par Onyxia (voir `.env.example`).

## Dataset
- **Nom** : Demandes de valeurs foncieres geolocalisees (DVF), departement 90, annees 2022, 2023, 2024.
- **URL** : https://files.data.gouv.fr/geo-dvf/latest/csv/ (`<annee>/departements/90.csv.gz`), page : https://www.data.gouv.fr/fr/datasets/demandes-de-valeurs-foncieres-geolocalisees/
- **Licence** : Licence Ouverte / Open Licence Etalab 2.0. Conditions d'usage DVF : pas de reidentification des personnes ; seuls des agregats par commune sont publies.
- **Date de telechargement** : 2026-11-26.
- **Taille** : 3 858 981 octets (3,86 Mo) en CSV, 22 360 lignes, 40 colonnes ; 507 345 octets compresses (.gz).

## Problematique
Entre 2022 et 2024, comment le prix median au m2 des maisons et des appartements a-t-il evolue dans le Territoire de Belfort ? Le resultat est calcule pour le departement, pour Belfort, pour le reste du departement et pour chaque commune comptant au moins 10 ventes par an et par type de bien. Les evolutions observees sont-elles significatives au regard du nombre de ventes ?

## Chemins S3
- Bucket : `s3://user-o-ba-ece/`
- Donnees brutes : `s3://user-o-ba-ece/bigdata_project/raw/`
- Donnees traitees : `s3://user-o-ba-ece/bigdata_project/silver/`, `.../gold/`

## Reproduction
TODO (sequence 8)
