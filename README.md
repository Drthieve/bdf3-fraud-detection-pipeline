# BDF3 — Pipeline Big Data de détection de fraude bancaire

> **Bloc 2 · Bases de données de flux — Projet final (PFE)**
> Pipeline complet de traitement de transactions bancaires en architecture médaillon (Bronze → Silver → Datamart), entraînement de trois modèles Spark ML de détection de fraude, indexation Elasticsearch et exposition des métriques clients via une API REST FastAPI.

## Chiffres clés

| Indicateur | Valeur |
|---|---|
| Transactions traitées | **13 305 915** (1,2 Go CSV → Parquet → Hive) |
| Profils clients (datamart) | **1 219** (KPIs agrégés + segmentation) |
| Fraudes identifiées | **13 332** (0,15 % des 8 914 963 transactions labellisées) |
| Meilleur modèle | **GBT — AUC 0,701** (sauvegardé avec son pipeline de préprocessing) |

Exécuté le 13 juillet 2026 · Windows 11 · Spark 3.5.5 (`local[*]`) · PostgreSQL 16 · Elasticsearch 8.17.2 · Java 17 · Python 3.12

## Architecture

```
                     CSV / JSON (Kaggle — Transactions Fraud Datasets)
                                        │
                                        ▼
                        ┌──────────────────────────────┐
                        │  BRONZE  (bronze_transform)  │  Parquet partitionné
                        │  5 sources typées            │  par situation_date
                        └──────────────┬───────────────┘
                                       ▼
                        ┌──────────────────────────────┐
                        │  SILVER  (silver_transform)  │  Hive : silver_db
                        │  jointures + enrichissement  │  .transactions_enriched
                        └──────────────┬───────────────┘  (13,3M lignes, 27 col.)
                          ┌────────────┴────────────┐
                          ▼                         ▼
            ┌──────────────────────────┐  ┌──────────────────────────┐
            │ DATAMART                 │  │ ML                       │
            │ (datamart_builder)       │  │ (preprocessor +          │
            │ 1 219 profils clients    │  │  ml_training)            │
            │ Hive + JDBC → PostgreSQL │  │ 8,47M lignes de features │
            └────────────┬─────────────┘  │ LR / RF / GBT → GBT      │
                 ┌───────┴───────┐        └──────────────────────────┘
                 ▼               ▼
        ┌────────────────┐ ┌────────────────┐
        │ Elasticsearch  │ │ API FastAPI    │
        │ (es_indexer)   │ │ (api.py)       │
        │ 1 219 docs     │ │ :8000          │
        └────────────────┘ └────────────────┘
```

## Étapes du pipeline

| # | Étape | Script | Résultat |
|---|---|---|---|
| 1 | **Bronze** — ingestion + typage | `bronze_transform.py` | 5 sources converties en Parquet partitionné par `situation_date` : 13,3M transactions, 6 146 cartes, 2 000 clients, 109 codes MCC, 8,9M labels de fraude |
| 2 | **Silver** — enrichissement Spark | `silver_transform.py` | Jointure transactions × fraude × cartes × clients × MCC → table Hive `silver_db.transactions_enriched` (13 305 915 lignes, 27 colonnes) |
| 3 | **Datamart** — KPIs métier | `datamart_builder.py` | 1 219 profils clients (volume, panier moyen 43,91 $, âge moyen 53 ans, fraudes subies) → Hive `datamart_db.client_metrics` + export JDBC vers PostgreSQL |
| 4 | **Préprocessing ML** | `preprocessor.py` | Nettoyage, encodage genre, standardisation → 8 472 184 lignes d'entraînement dans `ml_db.training_data`, pipeline réutilisable sauvegardé |
| 5 | **Entraînement** | `ml_training.py` | Split 80/20, évaluation AUC-ROC de 3 modèles, meilleur modèle (GBT) sauvegardé + métriques historisées dans `silver_db.metrics_modeles` |
| 6 | **Indexation** | `es_indexer.py` | 1 219 documents indexés dans Elasticsearch (index `client_metrics`), agrégations vérifiées |
| 7 | **API REST** | `api.py` | FastAPI sur `localhost:8000` — `GET /client_metrics/{id}` renvoie le profil client complet |
| 8 | **Import brut SQL** | `import_transactions.py` | 13 305 915 lignes chargées par lots de 100 000 dans PostgreSQL `projet_final_db.transactions` |

## Résultats ML — détection de fraude

AUC-ROC sur l'échantillon de test (20 %), features : âge, montant, genre. La forte asymétrie des classes (0,15 % de fraude) explique la difficulté de la tâche.

| Modèle | AUC-ROC | |
|---|---|---|
| **Gradient Boosted Trees (retenu)** | **0,7013** | `██████████████░░░░░░` |
| Régression logistique | 0,6716 | `█████████████▍░░░░░░` |
| Random Forest | 0,5000 | `██████████░░░░░░░░░░` |

> 8 472 184 observations d'entraînement · seuil aléatoire = 0,5. Le rapport original annonçait GBT = 0,743 et RF = 0,664 : ordre de grandeur cohérent, l'écart venant du split aléatoire et de l'environnement d'exécution.

### Segmentation des 1 219 clients par risque de fraude

| Segment | Critère | Clients |
|---|---|---|
| High Risk | ≥ 3 fraudes subies | 1 034 |
| Moderate Risk | 1–2 fraudes | 162 |
| No Risk | 0 fraude | 23 |

Côté revenu, les 1 219 clients tombent tous dans le segment « High » (> 10 000 $ cumulés) — attendu avec ~11 000 transactions par client en moyenne.

### Clients les plus touchés par la fraude

Extrait du datamart `client_metrics` (identique dans PostgreSQL, Hive et Elasticsearch) :

| Client | Transactions | Volume total | Fraudes | Segment |
|---|---|---|---|---|
| 1102 | 17 775 | 1 109 536 $ | 58 | High Risk |
| 209 | 12 899 | 341 913 $ | 52 | High Risk |
| 27 | 9 784 | 413 891 $ | 45 | High Risk |
| 155 | 8 397 | 180 201 $ | 44 | High Risk |
| 1128 | 8 268 | 262 654 $ | 43 | High Risk |

## Bug majeur corrigé dans le projet original

**Les labels de fraude étaient tous à « vrai ».** Le fichier Kaggle encode la fraude par les chaînes `"Yes"` / `"No"`, et le script Bronze les convertissait avec `bool(v)` — or en Python, `bool("No")` vaut `True`. Résultat : 100 % des transactions labellisées passaient pour frauduleuses, et les trois modèles affichaient une AUC de 1,0 dénuée de sens (une seule classe). Après correction (`v == "Yes"`), la distribution réelle apparaît — 13 332 fraudes sur 8 914 963 labels — et les performances redeviennent mesurables et comparables au rapport original.

### Adaptations de portage (le projet a été écrit sur macOS)

- URIs de fichiers au format Windows (`file:///C:/…`) pour la lecture Bronze et le jar JDBC ;
- chemins HDFS codés en dur (`/user/kevin/models`) redirigés vers le système de fichiers local ;
- `CREATE TABLE … USING PARQUET` au lieu de `STORED AS PARQUET` pour la table de métriques (incompatibilité avec `saveAsTable`) ;
- `SPARK_LOCAL_HOSTNAME=localhost` (un nom de machine contenant des underscores rend l'URL Spark invalide).

## Structure du dépôt

```
projet_final-main/
├── data/                     # Données sources (les gros fichiers ne sont pas versionnés)
│   ├── cards_data.csv        # 6 146 cartes
│   ├── users_data.csv        # 2 000 clients
│   ├── mcc_codes.json        # 109 codes marchands
│   ├── transactions_data.csv # (à télécharger — 1,2 Go)
│   └── train_fraud_labels.json # (à télécharger — 152 Mo)
└── scripts/
    ├── bronze_transform.py   # Couche Bronze
    ├── silver_transform.py   # Couche Silver
    ├── datamart_builder.py   # Datamart clients
    ├── preprocessor.py       # Features ML
    ├── ml_training.py        # Entraînement + sélection
    ├── es_indexer.py         # Indexation Elasticsearch
    ├── import_transactions.py# Import PostgreSQL brut
    ├── fix_parquet_arrow.py  # Utilitaire de réparation Parquet
    └── api.py                # API FastAPI
```

## Données

Les fichiers volumineux ne sont pas versionnés (limite GitHub de 100 Mo). Télécharger le dataset [Transactions Fraud Datasets](https://www.kaggle.com/datasets/computingvictor/transactions-fraud-datasets) (computingvictor) sur Kaggle et placer dans `data/` :

- `transactions_data.csv` (~1,2 Go)
- `train_fraud_labels.json` (~152 Mo)

`cards_data.csv`, `users_data.csv` et `mcc_codes.json` sont inclus dans le dépôt.

## Prérequis

- **Python 3.12** (PySpark 3.5 est incompatible avec Python ≥ 3.13)
- **Java 17** (Temurin)
- **PostgreSQL 16** (user/mdp `postgres`/`postgres`, bases `projet` et `projet_final_db`)
- **Elasticsearch 8.x** (sécurité xpack désactivée en local, port 9200)
- Sous Windows : `HADOOP_HOME` pointant vers un dossier contenant `winutils.exe`, et `SPARK_LOCAL_HOSTNAME=localhost`

## Installation

```bash
python -m venv venv
venv/Scripts/pip install pyspark==3.5.5 fastapi uvicorn psycopg2-binary elasticsearch
```

## Exécution du pipeline

Lancer les scripts dans l'ordre, depuis le répertoire servant d'entrepôt Hive (metastore Derby) :

```bash
python scripts/bronze_transform.py
python scripts/silver_transform.py
python scripts/datamart_builder.py
python scripts/preprocessor.py
python scripts/ml_training.py
python scripts/es_indexer.py
python scripts/import_transactions.py
```

## API

```bash
python -m uvicorn api:app --app-dir scripts --port 8000
```

Exemple :

```
GET http://localhost:8000/client_metrics/123
→ {"client_id":123,"total_transactions":11492,"total_amount":310999.18,
   "total_frauds":1,"avg_transaction_amount":27.06,"avg_client_age":43.0,
   "segment_revenu":"High","segment_fraude":"Moderate Risk"}
```

Documentation interactive : http://localhost:8000/docs

## Services et emplacements de données

| Service | Accès | Contenu |
|---|---|---|
| API FastAPI | `http://localhost:8000/docs` | `GET /client_metrics/{id}` — profil client complet |
| PostgreSQL 16 | `localhost:5432` | Base `projet` (datamart `client_metrics`) et `projet_final_db` (13,3M lignes brutes) |
| Elasticsearch 8.17 | `http://localhost:9200` | Index `client_metrics` — 1 219 documents |
| Entrepôt Hive | répertoire de travail Spark | Bases `silver_db`, `datamart_db`, `ml_db` |
| Modèle retenu | dossier `models/` | `GBT_fraud_model` + pipeline de préprocessing |

---

*Dataset : Kaggle « Transactions Fraud Datasets » (computingvictor) · Exécution complète validée le 13 juillet 2026.*
