"""
Ingestion OpenFDA → MinIO (Data Lake)
--------------------------------------
Ce script :
1. Appelle l'API OpenFDA (drug/event = effets indésirables médicaments)
2. Pagine automatiquement pour récupérer N enregistrements
3. Stocke les données brutes en format Parquet dans MinIO
"""

import os
import json
import logging
from datetime import datetime
from typing import List, Dict, Optional

import requests
import pandas as pd
import boto3
from botocore.client import Config
import pyarrow as pa
import pyarrow.parquet as pq
import io

# ─────────────────────────────────────────
# Configuration (via variables d'env ou valeurs par défaut)
# ─────────────────────────────────────────
OPENFDA_BASE_URL = os.getenv("OPENFDA_API_URL", "https://api.fda.gov/drug/event.json")
OPENFDA_API_KEY  = os.getenv("OPENFDA_API_KEY", "")       # Optionnel, augmente les quotas

MINIO_ENDPOINT   = os.getenv("MINIO_ENDPOINT",   "http://localhost:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "minioadmin")
MINIO_BUCKET     = os.getenv("MINIO_BUCKET",     "openfda-datalake")

# Nombre total d'enregistrements à récupérer (max 1000 par appel API)
TOTAL_RECORDS    = int(os.getenv("TOTAL_RECORDS", "5000"))
BATCH_SIZE       = 100   # Enregistrements par appel API (max 100 sans clé, 1000 avec clé)

# ─────────────────────────────────────────
# Logging
# ─────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s"
)
logger = logging.getLogger(__name__)


# ─────────────────────────────────────────
# Connexion MinIO
# ─────────────────────────────────────────
def get_minio_client():
    """Crée et retourne un client S3 connecté à MinIO."""
    client = boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_ACCESS_KEY,
        aws_secret_access_key=MINIO_SECRET_KEY,
        config=Config(signature_version="s3v4"),
        region_name="us-east-1"
    )
    logger.info(f"Connecté à MinIO : {MINIO_ENDPOINT}")
    return client


# ─────────────────────────────────────────
# Appel API OpenFDA (avec pagination)
# ─────────────────────────────────────────
def fetch_openfda_batch(skip: int, limit: int) -> List[Dict]:
    """
    Récupère un batch d'effets indésirables depuis OpenFDA.
    
    Args:
        skip  : Offset de pagination
        limit : Nombre d'enregistrements à récupérer
    
    Returns:
        Liste de dictionnaires (1 dict = 1 signalement)
    """
    params = {
        "limit": limit,
        "skip": skip,
    }
    if OPENFDA_API_KEY:
        params["api_key"] = OPENFDA_API_KEY

    try:
        response = requests.get(OPENFDA_BASE_URL, params=params, timeout=30)
        response.raise_for_status()
        data = response.json()
        results = data.get("results", [])
        logger.info(f"  → Batch skip={skip} : {len(results)} enregistrements récupérés")
        return results

    except requests.exceptions.HTTPError as e:
        logger.error(f"Erreur HTTP : {e} (skip={skip})")
        return []
    except requests.exceptions.Timeout:
        logger.error(f"Timeout sur le batch skip={skip}")
        return []
    except Exception as e:
        logger.error(f"Erreur inattendue : {e}")
        return []


def fetch_all_records(total: int, batch_size: int) -> List[Dict]:
    """
    Pagine l'API OpenFDA pour récupérer `total` enregistrements.
    
    Returns:
        Liste complète de tous les enregistrements
    """
    all_records = []
    skip = 0

    logger.info(f"Début de l'ingestion : {total} enregistrements demandés (batches de {batch_size})")

    while skip < total:
        current_limit = min(batch_size, total - skip)
        batch = fetch_openfda_batch(skip=skip, limit=current_limit)

        if not batch:
            logger.warning(f"Batch vide à skip={skip}, arrêt de la pagination.")
            break

        all_records.extend(batch)
        skip += len(batch)

        # Sécurité : si l'API renvoie moins que demandé, on est à la fin
        if len(batch) < current_limit:
            logger.info("Fin des données disponibles sur l'API.")
            break

    logger.info(f"Total récupéré : {len(all_records)} enregistrements")
    return all_records


# ─────────────────────────────────────────
# Aplatissement des données JSON
# ─────────────────────────────────────────
def flatten_record(record: Dict) -> Dict:
    """
    Aplatit un enregistrement OpenFDA (JSON imbriqué → dict plat).
    On extrait les champs clés pour le Data Lake.
    
    Structure OpenFDA d'un adverse event :
    {
      "safetyreportid": "...",
      "receivedate": "20230101",
      "patient": {
        "patientonsetage": "45",
        "patientsex": "1",
        "reaction": [{"reactionmeddrapt": "Nausea"}, ...],
        "drug": [{"medicinalproduct": "ASPIRIN", ...}, ...]
      }
    }
    """
    flat = {}

    # ── Identifiants & dates
    flat["report_id"]         = record.get("safetyreportid", "")
    flat["receive_date"]      = record.get("receivedate", "")
    flat["receipt_date"]      = record.get("receiptdate", "")
    flat["serious"]           = record.get("serious", "")
    flat["serious_death"]     = record.get("seriousnessdeath", "")
    flat["serious_hospital"]  = record.get("seriousnesshospitalization", "")
    flat["report_country"]    = record.get("primarysource", {}).get("reportercountry", "")
    flat["qualification"]     = record.get("primarysource", {}).get("qualification", "")

    # ── Patient
    patient = record.get("patient", {})
    flat["patient_age"]       = patient.get("patientonsetage", "")
    flat["patient_age_unit"]  = patient.get("patientonsetageunit", "")
    flat["patient_sex"]       = patient.get("patientsex", "")
    flat["patient_weight"]    = patient.get("patientweight", "")

    # ── Réactions (on prend la première réaction principale)
    reactions = patient.get("reaction", [])
    if reactions:
        flat["reaction_primary"]  = reactions[0].get("reactionmeddrapt", "")
        flat["reaction_outcome"]  = reactions[0].get("reactionoutcome", "")
        flat["reaction_count"]    = len(reactions)
    else:
        flat["reaction_primary"]  = ""
        flat["reaction_outcome"]  = ""
        flat["reaction_count"]    = 0

    # ── Médicaments (on prend le premier médicament suspect)
    drugs = patient.get("drug", [])
    suspect_drugs = [d for d in drugs if d.get("drugcharacterization") == "1"]
    primary_drug  = suspect_drugs[0] if suspect_drugs else (drugs[0] if drugs else {})

    flat["drug_name"]             = primary_drug.get("medicinalproduct", "")
    flat["drug_characterization"] = primary_drug.get("drugcharacterization", "")
    flat["drug_indication"]       = primary_drug.get("drugindication", "")
    flat["drug_dose"]             = primary_drug.get("drugdosagetext", "")
    flat["drug_route"]            = primary_drug.get("drugroute", "")
    flat["drug_count"]            = len(drugs)

    return flat


# ─────────────────────────────────────────
# Sauvegarde en Parquet dans MinIO
# ─────────────────────────────────────────
def save_to_minio(records: List[Dict], client, run_date: str):
    """
    Convertit les enregistrements en DataFrame, puis en Parquet,
    et upload dans MinIO sous raw/year=.../month=.../
    """
    if not records:
        logger.error("Aucun enregistrement à sauvegarder.")
        return

    # Conversion en DataFrame
    df = pd.DataFrame(records)

    # Nettoyage minimal des types
    for col in df.columns:
        df[col] = df[col].astype(str).replace("nan", "").replace("None", "")

    logger.info(f"DataFrame créé : {df.shape[0]} lignes × {df.shape[1]} colonnes")

    # Conversion en Parquet (en mémoire)
    table  = pa.Table.from_pandas(df)
    buffer = io.BytesIO()
    pq.write_table(table, buffer)
    buffer.seek(0)

    # Chemin de stockage partitionné par date
    year  = run_date[:4]
    month = run_date[4:6]
    day   = run_date[6:8]
    s3_key = f"raw/year={year}/month={month}/day={day}/adverse_events_{run_date}.parquet"

    # Upload vers MinIO
    client.put_object(
        Bucket=MINIO_BUCKET,
        Key=s3_key,
        Body=buffer,
        ContentType="application/octet-stream"
    )

    logger.info(f"✅ Fichier Parquet uploadé : s3://{MINIO_BUCKET}/{s3_key}")
    logger.info(f"   Taille : {buffer.getbuffer().nbytes / 1024:.1f} KB")

    return s3_key


# ─────────────────────────────────────────
# Fonction principale
# ─────────────────────────────────────────
def run_ingestion():
    """Point d'entrée principal de l'ingestion."""
    run_date = datetime.now().strftime("%Y%m%d")
    logger.info("=" * 60)
    logger.info(f"DÉBUT INGESTION OpenFDA — {run_date}")
    logger.info("=" * 60)

    # 1. Connexion MinIO
    minio_client = get_minio_client()

    # 2. Récupération des données depuis l'API
    raw_records = fetch_all_records(total=TOTAL_RECORDS, batch_size=BATCH_SIZE)

    if not raw_records:
        logger.error("Aucune donnée récupérée. Arrêt.")
        return

    # 3. Aplatissement des enregistrements
    logger.info("Aplatissement des enregistrements JSON...")
    flat_records = [flatten_record(r) for r in raw_records]

    # 4. Sauvegarde dans MinIO en Parquet
    s3_key = save_to_minio(flat_records, minio_client, run_date)

    logger.info("=" * 60)
    logger.info(f"INGESTION TERMINÉE — {len(flat_records)} enregistrements")
    logger.info(f"Fichier : s3://{MINIO_BUCKET}/{s3_key}")
    logger.info("=" * 60)

    return {
        "records_count": len(flat_records),
        "s3_key": s3_key,
        "run_date": run_date
    }


if __name__ == "__main__":
    run_ingestion()
