"""
DAG Airflow — Pipeline OpenFDA COMPLET
----------------------------------------
Orchestration des étapes :
1. Extraction des données depuis l'API OpenFDA
2. Stockage dans le Data Lake (MinIO)
3. Exécution du traitement Spark
4. Chargement dans Snowflake
5. Transformations DBT
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago

# ─────────────────────────────────────────
# Arguments par défaut du DAG
# ─────────────────────────────────────────
default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

# ─────────────────────────────────────────
# Définition du DAG
# ─────────────────────────────────────────
with DAG(
    dag_id="openfda_pipeline",
    default_args=default_args,
    description="Pipeline OpenFDA : API → MinIO → Spark",
    schedule_interval="0 6 * * *",   # Tous les jours à 6h du matin
    start_date=days_ago(1),
    catchup=False,
    tags=["openfda", "data-engineering", "health"],
) as dag:

    # ─────────────────────────────────────
    # TÂCHE 1 — Ingestion API → MinIO
    # ─────────────────────────────────────
    def run_ingestion(**context):
        """
        Appelle l'API OpenFDA et stocke les données brutes
        en Parquet dans MinIO (dossier raw/).
        """
        import sys
        import os
        sys.path.insert(0, "/opt/airflow/ingestion")

        # Import du script d'ingestion
        from openfda_ingestion import run_ingestion as ingestion_fn

        # Surcharge des variables d'env si besoin
        os.environ["MINIO_ENDPOINT"]   = "http://minio:9000"
        os.environ["MINIO_ACCESS_KEY"] = "minioadmin"
        os.environ["MINIO_SECRET_KEY"] = "minioadmin"
        os.environ["MINIO_BUCKET"]     = "openfda-datalake"
        os.environ["TOTAL_RECORDS"]    = "5000"

        result = ingestion_fn()

        # Push du résultat vers XCom pour la tâche suivante
        context["ti"].xcom_push(key="ingestion_result", value=result)
        return result

    task_ingestion = PythonOperator(
        task_id="ingestion_api_vers_minio",
        python_callable=run_ingestion,
        provide_context=True,
    )

    # ─────────────────────────────────────
    # TÂCHE 2 — Vérification du fichier dans MinIO
    # ─────────────────────────────────────
    def check_minio_file(**context):
        """
        Vérifie que le fichier Parquet a bien été créé dans MinIO
        avant de lancer Spark.
        """
        import boto3
        from botocore.client import Config

        ti = context["ti"]
        result = ti.xcom_pull(task_ids="ingestion_api_vers_minio", key="ingestion_result")

        if not result or not result.get("s3_key"):
            raise ValueError("Aucun fichier trouvé dans MinIO après l'ingestion !")

        s3_key = result["s3_key"]
        records = result["records_count"]

        # Vérification via boto3
        client = boto3.client(
            "s3",
            endpoint_url="http://minio:9000",
            aws_access_key_id="minioadmin",
            aws_secret_access_key="minioadmin",
            config=Config(signature_version="s3v4"),
            region_name="us-east-1"
        )

        try:
            client.head_object(Bucket="openfda-datalake", Key=s3_key)
            print(f"✅ Fichier vérifié dans MinIO : {s3_key}")
            print(f"   {records} enregistrements ingérés")
        except Exception as e:
            raise ValueError(f"❌ Fichier introuvable dans MinIO : {s3_key} — {e}")

    task_check_minio = PythonOperator(
        task_id="verification_fichier_minio",
        python_callable=check_minio_file,
        provide_context=True,
    )

    # ─────────────────────────────────────
    # TÂCHE 3 — Traitement Spark via docker exec
    # ─────────────────────────────────────
    def run_spark_job(**context):
        """
        Lance le job Spark en exécutant spark-submit
        directement dans le container spark-master via subprocess.
        """
        import subprocess
        import sys

        cmd = [
            "docker", "exec", "spark-master",
            "/opt/spark/bin/spark-submit",
            "--packages", "org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262",
            "--conf", "spark.hadoop.fs.s3a.endpoint=http://minio:9000",
            "--conf", "spark.hadoop.fs.s3a.access.key=minioadmin",
            "--conf", "spark.hadoop.fs.s3a.secret.key=minioadmin",
            "--conf", "spark.hadoop.fs.s3a.path.style.access=true",
            "--conf", "spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem",
            "--conf", "spark.hadoop.fs.s3a.connection.ssl.enabled=false",
            "/opt/spark-apps/spark_transform.py"
        ]

        process = subprocess.Popen(
            cmd,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            universal_newlines=True
        )

        for line in process.stdout:
            print(line, end="")

        process.wait()
        if process.returncode != 0:
            raise Exception(f"❌ spark-submit a échoué avec le code : {process.returncode}")

        print("✅ Job Spark terminé avec succès !")

    task_spark = PythonOperator(
        task_id="traitement_spark",
        python_callable=run_spark_job,
        provide_context=True,
        dag=dag,
    )

    # ─────────────────────────────────────
    # TÂCHE 4 — Chargement Snowflake
    # ─────────────────────────────────────
    def run_load_snowflake(**context):
        """
        Charge les données traitées depuis MinIO (processed/)
        vers Snowflake table RAW.ADVERSE_EVENTS_RAW.
        """
        import sys
        import os
        sys.path.insert(0, "/opt/airflow/ingestion")

        os.environ["MINIO_ENDPOINT"]      = "http://minio:9000"
        os.environ["MINIO_ACCESS_KEY"]    = "minioadmin"
        os.environ["MINIO_SECRET_KEY"]    = "minioadmin"
        os.environ["MINIO_BUCKET"]        = "openfda-datalake"
        os.environ["SNOWFLAKE_ACCOUNT"]   = "xofejcy-wd50536"
        os.environ["SNOWFLAKE_USER"]      = "Merveille"
        os.environ["SNOWFLAKE_PASSWORD"]  = "HEYuSAMz6xyT853"
        os.environ["SNOWFLAKE_DATABASE"]  = "OPENFDA_DW"
        os.environ["SNOWFLAKE_SCHEMA"]    = "RAW"
        os.environ["SNOWFLAKE_WAREHOUSE"] = "COMPUTE_WH"

        from load_to_snowflake import run_load
        run_load()

    task_snowflake = PythonOperator(
        task_id="chargement_snowflake",
        python_callable=run_load_snowflake,
        provide_context=True,
    )

    # ─────────────────────────────────────
    # TÂCHE 5 — Transformations DBT
    # ─────────────────────────────────────
    def run_dbt(**context):
        """
        Lance les modèles DBT via Docker pour créer
        les tables analytiques dans Snowflake.
        """
        import subprocess
        import os

        # Chemin absolu du dossier dbt sur la machine hôte
        dbt_host_path = os.getenv(
            "DBT_HOST_PATH",
            "C:/Users/PC/Desktop/Projet_final_Stock_et_transformation_donnees/dbt"
        )

        cmd = [
            "docker", "run", "--rm",
            "-v", f"{dbt_host_path}:/usr/app/dbt",
            "-v", f"{dbt_host_path}/profiles.yml:/root/.dbt/profiles.yml",
            "--network", "projet_final_stock_et_transformation_donnees_default",
            "ghcr.io/dbt-labs/dbt-snowflake:1.7.0",
            "run",
            "--project-dir", "/usr/app/dbt",
            "--profiles-dir", "/root/.dbt"
        ]

        process = subprocess.Popen(
            cmd,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            universal_newlines=True
        )

        for line in process.stdout:
            print(line, end="")

        process.wait()
        if process.returncode != 0:
            raise Exception(f"❌ DBT run a échoué avec le code : {process.returncode}")

        print("✅ DBT run terminé avec succès !")

    task_dbt = PythonOperator(
        task_id="transformations_dbt",
        python_callable=run_dbt,
        provide_context=True,
    )

    # ─────────────────────────────────────
    # TÂCHE 6 — Notification fin de pipeline
    # ─────────────────────────────────────
    def notify_success(**context):
        """Log de fin de pipeline avec résumé."""
        run_date = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        print("=" * 60)
        print(f"✅ PIPELINE OPENFDA TERMINÉ — {run_date}")
        print("=" * 60)
        print("Étapes complétées :")
        print("  1. ✅ Ingestion API OpenFDA → MinIO (raw/)")
        print("  2. ✅ Vérification fichier MinIO")
        print("  3. ✅ Traitement Spark → MinIO (processed/)")
        print("  4. ✅ Chargement Snowflake RAW")
        print("  5. ✅ Transformations DBT → Snowflake ANALYTICS")
        print("=" * 60)

    task_notify = PythonOperator(
        task_id="notification_succes",
        python_callable=notify_success,
        provide_context=True,
    )

    # ─────────────────────────────────────
    # Définition de l'ordre des tâches
    # ─────────────────────────────────────
    task_ingestion >> task_check_minio >> task_spark >> task_snowflake >> task_dbt >> task_notify
