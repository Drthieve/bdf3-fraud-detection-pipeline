# Projet BDF3 — Pipeline Big Data de détection de fraude bancaire

Pipeline complet de traitement de transactions bancaires (architecture médaillon Bronze / Silver / Datamart) avec entraînement de modèles de détection de fraude, indexation Elasticsearch et exposition des métriques clients via une API REST.

## Architecture

```
CSV/JSON (Kaggle) → Bronze (Parquet) → Silver (Hive) → Datamart (PostgreSQL)
                                          ↓
                                   ML (Spark MLlib)          Elasticsearch
                                          ↓                        ↑
                                   Modèle GBT sauvegardé     API FastAPI
```

## Scripts (`scripts/`)

| Script | Rôle |
|---|---|
| `preprocessor.py` | Prétraitement des données brutes |
| `bronze_transform.py` | Ingestion CSV/JSON → Parquet partitionné par date |
| `silver_transform.py` | Nettoyage et enrichissement → tables Hive `silver_db` |
| `datamart_builder.py` | Agrégats clients → PostgreSQL (`client_metrics`) et `datamart_db` |
| `ml_training.py` | Entraînement LogisticRegression / RandomForest / GBT sur les labels de fraude |
| `es_indexer.py` | Indexation des métriques clients dans Elasticsearch |
| `import_transactions.py` | Import des transactions dans PostgreSQL |
| `api.py` | API FastAPI — `GET /client_metrics/{client_id}` |

## Données

Les fichiers volumineux ne sont pas versionnés (limite GitHub de 100 Mo). Télécharger le dataset [Transactions Fraud Datasets](https://www.kaggle.com/datasets/computingvictor/transactions-fraud-datasets) sur Kaggle et placer dans `data/` :

- `transactions_data.csv` (~1,2 Go)
- `train_fraud_labels.json` (~150 Mo)
- `cards_data.csv`, `users_data.csv`, `mcc_codes.json` (inclus dans le dépôt)

## Prérequis

- Python 3.12 (PySpark 3.5 est incompatible avec Python ≥ 3.13)
- Java 17 (Temurin)
- PostgreSQL 16, Elasticsearch 8.x
- Sous Windows : `HADOOP_HOME` pointant vers un dossier contenant `winutils.exe`, et `SPARK_LOCAL_HOSTNAME=localhost` si le nom de machine contient des underscores

## Installation

```bash
python -m venv venv
venv/Scripts/pip install pyspark==3.5.5 fastapi uvicorn psycopg2-binary elasticsearch
```

## Exécution du pipeline

```bash
python scripts/bronze_transform.py
python scripts/silver_transform.py
python scripts/datamart_builder.py
python scripts/ml_training.py
python scripts/es_indexer.py
```

## API

```bash
python -m uvicorn api:app --app-dir scripts --port 8000
```

Exemple : `GET http://localhost:8000/client_metrics/123`

## Résultats ML (AUC)

| Modèle | AUC |
|---|---|
| GBTClassifier (retenu) | 0,701 |
| LogisticRegression | 0,672 |
| RandomForest | 0,500 |

Distribution des labels : 13 332 fraudes sur 8 914 963 transactions labellisées (0,15 %).
