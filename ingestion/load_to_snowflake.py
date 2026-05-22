"""
Chargement MinIO (processed/) → Snowflake RAW
----------------------------------------------
Ce script lit les données Parquet traitées par Spark dans MinIO
et les charge dans la table Snowflake OPENFDA_DW.RAW.ADVERSE_EVENTS_RAW
"""

import os
import io
import logging
import boto3
import pandas as pd
import snowflake.connector
from botocore.client import Config

# ── Config MinIO
MINIO_ENDPOINT   = os.getenv("MINIO_ENDPOINT",   "http://localhost:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "minioadmin")
MINIO_BUCKET     = os.getenv("MINIO_BUCKET",     "openfda-datalake")

# ── Config Snowflake
SF_ACCOUNT   = os.getenv("SNOWFLAKE_ACCOUNT",   "xofejcy-wd50536")
SF_USER      = os.getenv("SNOWFLAKE_USER",      "Merveille")
SF_PASSWORD  = os.getenv("SNOWFLAKE_PASSWORD",  "HEYuSAMz6xyT853")
SF_DATABASE  = os.getenv("SNOWFLAKE_DATABASE",  "OPENFDA_DW")
SF_SCHEMA    = os.getenv("SNOWFLAKE_SCHEMA",    "RAW")
SF_WAREHOUSE = os.getenv("SNOWFLAKE_WAREHOUSE", "COMPUTE_WH")
SF_TABLE     = "ADVERSE_EVENTS_RAW"

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)


def get_minio_client():
    return boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_ACCESS_KEY,
        aws_secret_access_key=MINIO_SECRET_KEY,
        config=Config(signature_version="s3v4"),
        region_name="us-east-1"
    )


def read_parquet_from_minio(client) -> pd.DataFrame:
    """Lit tous les fichiers Parquet du dossier processed/."""
    logger.info("Lecture des fichiers Parquet depuis MinIO processed/...")

    response = client.list_objects_v2(Bucket=MINIO_BUCKET, Prefix="processed/")
    files = [obj["Key"] for obj in response.get("Contents", []) if obj["Key"].endswith(".parquet")]

    if not files:
        raise ValueError("Aucun fichier Parquet trouvé dans processed/")

    dfs = []
    for key in files:
        logger.info(f"  Lecture : {key}")
        obj = client.get_object(Bucket=MINIO_BUCKET, Key=key)
        df = pd.read_parquet(io.BytesIO(obj["Body"].read()))
        dfs.append(df)

    df_all = pd.concat(dfs, ignore_index=True)
    logger.info(f"Total : {len(df_all)} lignes chargées depuis MinIO")
    return df_all


def load_to_snowflake(df: pd.DataFrame):
    """Charge le DataFrame dans Snowflake via write_pandas."""
    from snowflake.connector.pandas_tools import write_pandas

    logger.info(f"Connexion à Snowflake ({SF_ACCOUNT})...")
    conn = snowflake.connector.connect(
        account=SF_ACCOUNT,
        user=SF_USER,
        password=SF_PASSWORD,
        database=SF_DATABASE,
        schema=SF_SCHEMA,
        warehouse=SF_WAREHOUSE
    )

    # Création de la table si elle n'existe pas
    cursor = conn.cursor()
    cursor.execute(f"USE DATABASE {SF_DATABASE}")
    cursor.execute(f"USE SCHEMA {SF_SCHEMA}")

    # Normalisation des noms de colonnes (majuscules pour Snowflake)
    df.columns = [c.upper() for c in df.columns]

    logger.info(f"Chargement de {len(df)} lignes dans {SF_DATABASE}.{SF_SCHEMA}.{SF_TABLE}...")
    success, nchunks, nrows, _ = write_pandas(
        conn=conn,
        df=df,
        table_name=SF_TABLE,
        auto_create_table=True,
        overwrite=True
    )

    if success:
        logger.info(f"✅ {nrows} lignes chargées avec succès dans Snowflake !")
    else:
        logger.error("❌ Échec du chargement dans Snowflake")

    cursor.close()
    conn.close()


def run_load():
    logger.info("=" * 60)
    logger.info("DÉBUT CHARGEMENT MinIO → Snowflake")
    logger.info("=" * 60)

    minio_client = get_minio_client()
    df = read_parquet_from_minio(minio_client)
    load_to_snowflake(df)

    logger.info("=" * 60)
    logger.info("CHARGEMENT TERMINÉ")
    logger.info("=" * 60)


if __name__ == "__main__":
    run_load()
