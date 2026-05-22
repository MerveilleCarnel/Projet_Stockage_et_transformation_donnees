"""
Spark Job — Nettoyage & Enrichissement OpenFDA
-----------------------------------------------
Ce script :
1. Lit les données brutes Parquet depuis MinIO (raw/)
2. Nettoie les valeurs manquantes et aberrantes
3. Enrichit les données (colonnes dérivées)
4. Écrit les données traitées en Parquet dans MinIO (processed/)
"""

import os
import logging
from datetime import datetime

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, FloatType

# ─────────────────────────────────────────
# Configuration
# ─────────────────────────────────────────
MINIO_ENDPOINT   = os.getenv("MINIO_ENDPOINT",   "http://localhost:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "minioadmin")
MINIO_BUCKET     = os.getenv("MINIO_BUCKET",     "openfda-datalake")

RUN_DATE = os.getenv("RUN_DATE", datetime.now().strftime("%Y%m%d"))

INPUT_PATH  = f"s3a://{MINIO_BUCKET}/raw/"
OUTPUT_PATH = f"s3a://{MINIO_BUCKET}/processed/"

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)


# ─────────────────────────────────────────
# Initialisation de la session Spark
# ─────────────────────────────────────────
def create_spark_session() -> SparkSession:
    """
    Crée une session Spark. La config S3A est passée
    via spark-submit (--conf ...), pas dans le code.
    """
    spark = (
        SparkSession.builder
        .appName("OpenFDA_Cleaning_Enrichment")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    logger.info("Session Spark créée avec succès")
    return spark


# ─────────────────────────────────────────
# 1. Lecture des données brutes
# ─────────────────────────────────────────
def read_raw_data(spark: SparkSession):
    """Lit tous les fichiers Parquet du dossier raw/."""
    logger.info(f"Lecture des données brutes depuis : {INPUT_PATH}")
    df = spark.read.parquet(INPUT_PATH)
    logger.info(f"Données brutes : {df.count()} lignes × {len(df.columns)} colonnes")
    return df


# ─────────────────────────────────────────
# 2. Nettoyage des données
# ─────────────────────────────────────────
def clean_data(df):
    """
    Nettoyage :
    - Suppression des doublons
    - Gestion des valeurs manquantes
    - Correction des types
    - Filtrage des valeurs aberrantes
    """
    logger.info("Début du nettoyage...")
    initial_count = df.count()

    # ── Suppression des doublons sur report_id
    df = df.dropDuplicates(["report_id"])
    logger.info(f"  Après déduplication : {df.count()} lignes (supprimé {initial_count - df.count()})")

    # ── Remplacement des chaînes vides par null
    for col_name in df.columns:
        df = df.withColumn(
            col_name,
            F.when(F.col(col_name) == "", None).otherwise(F.col(col_name))
        )

    # ── Conversion des colonnes numériques
    df = df.withColumn("patient_age",    F.col("patient_age").cast(FloatType()))
    df = df.withColumn("patient_weight", F.col("patient_weight").cast(FloatType()))
    df = df.withColumn("reaction_count", F.col("reaction_count").cast(IntegerType()))
    df = df.withColumn("drug_count",     F.col("drug_count").cast(IntegerType()))

    # ── Filtrage des âges aberrants (entre 0 et 120 ans)
    df = df.withColumn(
        "patient_age",
        F.when((F.col("patient_age") >= 0) & (F.col("patient_age") <= 120),
               F.col("patient_age")).otherwise(None)
    )

    # ── Filtrage des poids aberrants (entre 1 et 500 kg)
    df = df.withColumn(
        "patient_weight",
        F.when((F.col("patient_weight") >= 1) & (F.col("patient_weight") <= 500),
               F.col("patient_weight")).otherwise(None)
    )

    # ── Suppression des lignes sans report_id (clé primaire)
    df = df.filter(F.col("report_id").isNotNull())

    logger.info(f"  Après nettoyage : {df.count()} lignes")
    return df


# ─────────────────────────────────────────
# 3. Enrichissement des données
# ─────────────────────────────────────────
def enrich_data(df):
    """
    Enrichissement :
    - Décodage des codes en labels lisibles
    - Extraction année/mois depuis receive_date
    - Calcul de colonnes dérivées
    """
    logger.info("Début de l'enrichissement...")

    # ── Décodage du sexe patient (1=Homme, 2=Femme)
    df = df.withColumn(
        "patient_sex_label",
        F.when(F.col("patient_sex") == "1", "Male")
         .when(F.col("patient_sex") == "2", "Female")
         .otherwise("Unknown")
    )

    # ── Décodage de la gravité (1=Oui, 2=Non)
    df = df.withColumn(
        "is_serious",
        F.when(F.col("serious") == "1", True)
         .when(F.col("serious") == "2", False)
         .otherwise(None)
    )

    # ── Décodage décès
    df = df.withColumn(
        "caused_death",
        F.when(F.col("serious_death") == "1", True).otherwise(False)
    )

    # ── Décodage hospitalisation
    df = df.withColumn(
        "caused_hospitalization",
        F.when(F.col("serious_hospital") == "1", True).otherwise(False)
    )

    # ── Décodage outcome de la réaction
    outcome_map = {
        "1": "Recovered",
        "2": "Recovering",
        "3": "Not recovered",
        "4": "Recovered with sequelae",
        "5": "Fatal",
        "6": "Unknown"
    }
    outcome_expr = F.col("reaction_outcome")
    for code, label in outcome_map.items():
        outcome_expr = F.when(F.col("reaction_outcome") == code, label).otherwise(outcome_expr)
    df = df.withColumn("reaction_outcome_label", outcome_expr)

    # ── Décodage de la voie d'administration
    route_map = {
        "001": "Auricular", "002": "Buccal",   "003": "Cutaneous",
        "004": "Dental",    "005": "Endocervical", "048": "Oral",
        "051": "Parenteral","058": "Subcutaneous", "065": "Transdermal"
    }
    route_expr = F.col("drug_route")
    for code, label in route_map.items():
        route_expr = F.when(F.col("drug_route") == code, label).otherwise(route_expr)
    df = df.withColumn("drug_route_label", route_expr)

    # ── Extraction année et mois depuis receive_date (format YYYYMMDD)
    df = df.withColumn(
        "receive_year",
        F.when(F.length(F.col("receive_date")) == 8,
               F.col("receive_date").substr(1, 4)).otherwise(None)
    )
    df = df.withColumn(
        "receive_month",
        F.when(F.length(F.col("receive_date")) == 8,
               F.col("receive_date").substr(5, 2)).otherwise(None)
    )
    df = df.withColumn(
        "receive_date_formatted",
        F.when(F.length(F.col("receive_date")) == 8,
               F.to_date(F.col("receive_date"), "yyyyMMdd")).otherwise(None)
    )

    # ── Tranche d'âge
    df = df.withColumn(
        "age_group",
        F.when(F.col("patient_age") < 18,  "Child (0-17)")
         .when(F.col("patient_age") < 40,  "Young Adult (18-39)")
         .when(F.col("patient_age") < 60,  "Adult (40-59)")
         .when(F.col("patient_age") < 80,  "Senior (60-79)")
         .when(F.col("patient_age") >= 80, "Elderly (80+)")
         .otherwise("Unknown")
    )

    # ── Normalisation du nom du médicament (majuscules, trim)
    df = df.withColumn(
        "drug_name_clean",
        F.upper(F.trim(F.col("drug_name")))
    )

    # ── Normalisation de la réaction (majuscules, trim)
    df = df.withColumn(
        "reaction_primary_clean",
        F.upper(F.trim(F.col("reaction_primary")))
    )

    logger.info(f"  Enrichissement terminé : {len(df.columns)} colonnes")
    return df


# ─────────────────────────────────────────
# 4. Sauvegarde dans MinIO (processed/)
# ─────────────────────────────────────────
def save_processed_data(df, run_date: str):
    """
    Sauvegarde les données traitées en Parquet partitionné
    dans le dossier processed/ de MinIO.
    """
    year  = run_date[:4]
    month = run_date[4:6]
    output = f"{OUTPUT_PATH}year={year}/month={month}/"

    logger.info(f"Écriture des données traitées vers : {output}")

    (
        df.write
          .mode("overwrite")
          .parquet(output)
    )

    logger.info(f"✅ Données traitées sauvegardées : {output}")
    return output


# ─────────────────────────────────────────
# 5. Statistiques de contrôle qualité
# ─────────────────────────────────────────
def print_quality_stats(df):
    """Affiche des statistiques pour valider la qualité des données."""
    logger.info("=" * 50)
    logger.info("STATISTIQUES DE QUALITÉ")
    logger.info("=" * 50)

    total = df.count()
    logger.info(f"Total lignes      : {total}")
    logger.info(f"Total colonnes    : {len(df.columns)}")

    # Taux de remplissage des colonnes clés
    key_cols = ["report_id", "drug_name_clean", "reaction_primary_clean",
                "patient_age", "patient_sex_label", "is_serious"]
    for col in key_cols:
        non_null = df.filter(F.col(col).isNotNull()).count()
        pct = round(non_null / total * 100, 1) if total > 0 else 0
        logger.info(f"  {col:<30} : {pct}% rempli ({non_null}/{total})")

    # Distribution sexe
    logger.info("\nDistribution par sexe :")
    df.groupBy("patient_sex_label").count().show()

    # Distribution gravité
    logger.info("Distribution par gravité :")
    df.groupBy("is_serious").count().show()

    # Top 5 médicaments
    logger.info("Top 5 médicaments :")
    df.groupBy("drug_name_clean").count().orderBy(F.desc("count")).limit(5).show()

    # Top 5 réactions
    logger.info("Top 5 réactions :")
    df.groupBy("reaction_primary_clean").count().orderBy(F.desc("count")).limit(5).show()


# ─────────────────────────────────────────
# Fonction principale
# ─────────────────────────────────────────
def run_spark_job():
    logger.info("=" * 60)
    logger.info(f"DÉBUT JOB SPARK — {RUN_DATE}")
    logger.info("=" * 60)

    spark = create_spark_session()

    try:
        # 1. Lecture
        df_raw = read_raw_data(spark)

        # 2. Nettoyage
        df_clean = clean_data(df_raw)

        # 3. Enrichissement
        df_enriched = enrich_data(df_clean)

        # 4. Statistiques qualité
        print_quality_stats(df_enriched)

        # 5. Sauvegarde
        output_path = save_processed_data(df_enriched, RUN_DATE)

        logger.info("=" * 60)
        logger.info("JOB SPARK TERMINÉ AVEC SUCCÈS")
        logger.info(f"Output : {output_path}")
        logger.info("=" * 60)

    finally:
        spark.stop()


if __name__ == "__main__":
    run_spark_job()
