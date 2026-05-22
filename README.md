# Projet Final — Stockage et Traitement des Données Distribuées

## Présentation du projet

Ce projet implémente une **pipeline de données distribuée complète** permettant l'analyse des effets indésirables des médicaments à partir des données de l'API OpenFDA. Il couvre l'ensemble du cycle de vie de la donnée : ingestion, stockage, traitement, transformation, chargement en entrepôt de données, orchestration et monitoring.

---

## API utilisée — OpenFDA

**URL** : `https://api.fda.gov/drug/event.json`

L'API OpenFDA est une API publique et gratuite mise à disposition par la FDA (Food and Drug Administration américaine). Elle expose des données sur les **effets indésirables des médicaments** (adverse drug events) signalés par les professionnels de santé et les patients.

### Description des données

Chaque enregistrement représente un signalement d'effet indésirable et contient :

| Champ | Description |
|---|---|
| `report_id` | Identifiant unique du signalement |
| `receive_date` | Date de réception du signalement |
| `serious` | Indicateur de gravité (1=Oui, 2=Non) |
| `patient_age` | Âge du patient |
| `patient_sex` | Sexe du patient |
| `drug_name` | Nom du médicament suspect |
| `drug_indication` | Indication thérapeutique |
| `drug_route` | Voie d'administration |
| `reaction_primary` | Réaction principale observée |
| `reaction_outcome` | Issue de la réaction |
| `report_country` | Pays du déclarant |

---

## Architecture du pipeline

```
┌─────────────┐     ┌──────────────────┐     ┌──────────────┐
│  OpenFDA    │────▶│   Data Lake      │────▶│    Spark     │
│    API      │     │   (MinIO/S3)     │     │  (Nettoyage) │
└─────────────┘     │  raw/ ──▶ proc/ │     └──────┬───────┘
                    └──────────────────┘            │
                                                    ▼
┌─────────────┐     ┌──────────────────┐     ┌──────────────┐
│  Snowflake  │◀────│      DBT         │◀────│  Snowflake   │
│  ANALYTICS  │     │ (Transformations)│     │     RAW      │
└─────────────┘     └──────────────────┘     └──────────────┘

                 ┌─────────────────────────────┐
                 │     Apache Airflow DAG       │
                 │  (Orchestration complète)    │
                 └─────────────────────────────┘

                 ┌──────────────┐  ┌──────────┐
                 │  Prometheus  │─▶│  Grafana │
                 │  (Métriques) │  │(Dashboard│
                 └──────────────┘  └──────────┘
```

---

## Outils utilisés

| Outil | Rôle | Version |
|---|---|---|
| **Apache Airflow** | Orchestration du pipeline | 2.8.1 |
| **Apache Spark** | Traitement et nettoyage des données | 3.5.0 |
| **MinIO** | Data Lake (stockage S3-compatible) | latest |
| **DBT** | Transformations et modélisation analytique | 1.7.0 |
| **Snowflake** | Data Warehouse analytique | - |
| **Prometheus** | Collecte des métriques | latest |
| **Grafana** | Visualisation du monitoring | latest |
| **Docker / Docker Compose** | Conteneurisation | - |
| **Python** | Scripts d'ingestion et de chargement | 3.x |

---

## Modèle analytique (schéma en étoile)

```
         dim_drug
            │
dim_patient─┤
            ├──▶ fact_adverse_events
dim_reaction┤
            │
         dim_date
```

| Table | Type | Description |
|---|---|---|
| `fact_adverse_events` | Faits | 1 ligne = 1 signalement d'effet indésirable |
| `dim_drug` | Dimension | Médicaments (nom, indication, voie) |
| `dim_patient` | Dimension | Profils patients (sexe, tranche d'âge) |
| `dim_reaction` | Dimension | Types de réactions (nom, issue) |
| `dim_date` | Dimension | Dates (année, mois, trimestre) |

---

## Structure du projet

```
Projet_final_Stock_et_transformation_donnees/
├── docker-compose.yml          # Infrastructure complète
├── requirements.txt            # Dépendances Python
│
├── dags/
│   └── openfda_pipeline.py     # DAG Airflow (orchestration)
│
├── ingestion/
│   ├── openfda_ingestion.py    # Ingestion API → MinIO
│   └── load_to_snowflake.py    # Chargement MinIO → Snowflake
│
├── spark/
│   └── spark_transform.py      # Job Spark (nettoyage + enrichissement)
│
├── dbt/
│   ├── dbt_project.yml
│   ├── profiles.yml
│   ├── packages.yml
│   └── models/
│       ├── staging/
│       │   ├── sources.yml
│       │   └── stg_adverse_events.sql
│       └── marts/
│           ├── dim_drug.sql
│           ├── dim_patient.sql
│           ├── dim_reaction.sql
│           ├── dim_date.sql
│           └── fact_adverse_events.sql
│
└── monitoring/
    ├── prometheus.yml
    └── grafana/
        └── provisioning/
            ├── datasources/
            │   └── prometheus.yml
            └── dashboards/
                ├── dashboard.yml
                └── openfda_pipeline.json
```

---

## Instructions d'exécution

### Prérequis

- Docker Desktop installé et lancé
- Git
- Compte Snowflake (gratuit 30 jours)

### 1. Cloner le dépôt

```bash
git clone https://github.com/<votre-username>/Projet_final_Stock_et_transformation_donnees.git
cd Projet_final_Stock_et_transformation_donnees
```

### 2. Configurer Snowflake

Dans `dbt/profiles.yml`, renseignez vos credentials Snowflake :

```yaml
openfda_dbt:
  target: dev
  outputs:
    dev:
      type: snowflake
      account: <your-account>
      user: <your-user>
      password: <your-password>
```

### 3. Lancer l'infrastructure

```bash
docker-compose up -d
```

### 4. Corriger les permissions Spark (première fois)

```bash
docker exec -u root spark-master mkdir -p /home/spark/.ivy2/cache
docker exec -u root spark-master chmod -R 777 /home/spark/.ivy2
```

### 5. Accéder aux interfaces

| Service | URL | Identifiants |
|---|---|---|
| Airflow | http://localhost:8082 | admin / admin |
| MinIO | http://localhost:9001 | minioadmin / minioadmin |
| Spark UI | http://localhost:8083 | - |
| Grafana | http://localhost:3001 | admin / admin |
| Prometheus | http://localhost:9091 | - |

### 6. Lancer le pipeline

Dans Airflow :
1. Activer le DAG `openfda_pipeline`
2. Cliquer sur **▶ Trigger DAG**
3. Le pipeline s'exécute automatiquement de bout en bout

### 7. Exécution manuelle des étapes

```bash
# Ingestion
python ingestion/openfda_ingestion.py

# Spark
docker exec spark-master /opt/spark/bin/spark-submit \
  --packages "org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262" \
  /opt/spark-apps/spark_transform.py

# Chargement Snowflake
python ingestion/load_to_snowflake.py

# DBT
docker run --rm \
  -v ${PWD}/dbt:/usr/app/dbt \
  -v ${PWD}/dbt/profiles.yml:/root/.dbt/profiles.yml \
  ghcr.io/dbt-labs/dbt-snowflake:1.7.0 \
  run --project-dir /usr/app/dbt
```

---

## DAG Airflow

Le DAG `openfda_pipeline` orchestre les 6 étapes suivantes :

```
ingestion_api_vers_minio
        ↓
verification_fichier_minio
        ↓
traitement_spark
        ↓
chargement_snowflake
        ↓
transformations_dbt
        ↓
notification_succes
```

**Schedule** : tous les jours à 6h00 UTC (`0 6 * * *`)

---

## Monitoring

Le monitoring est assuré par **Prometheus + Grafana** :

- **Prometheus** collecte les métriques Airflow via StatsD Exporter
- **Grafana** visualise les métriques dans le dashboard **OpenFDA Pipeline Monitoring**

Métriques suivies :
- Nombre de DAG runs réussis / échoués
- Durée des exécutions
- Tâches en cours / en attente
- Historique des exécutions

---

## Auteur

Projet réalisé dans le cadre du **M2 Data Engineer** — Stockage et Traitement des Données Distribuées.
