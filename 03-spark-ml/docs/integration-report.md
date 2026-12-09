# Rapport Technique d’Intégration — Module `03-spark-ml` (Spark ML / Détection de Spam)

**Destinataire** : Chef d’équipe — Projet `IL-15-SPAM-DETECTION`  
**Module** : `03-spark-ml` (Étudiant 3)  
**Branche actuelle** : `feature/module-03-spark-ml` (cible d’intégration `feature/spark-ml` → `develop`)  
**Référentiel de contrat** : `02-storage-hudi/docs/integration-contracts.md` (branche `origin/feature/storage`, commit `d775ee5`)

---

## 1. Synthèse exécutive

Le socle **Phase 1 (Exploration Silver)** et **Phase 2 (Préparation NLP / Spark MLlib / Contrats Gold)** du Module `03-spark-ml` est **implémenté, vérifié statiquement et validé par 30 tests automatisés (`30 passed`, `0 failed`, `0 skipped`)** dans le conteneur Docker existant (**Python 3.11.18**, **OpenJDK 17.0.21.1**, **Apache Spark 3.5.1 / Scala 2.12**, **Apache Hudi 0.15.0**, **NumPy 2.4.6**).

> **Transparence sur l’état actuel** :
> - **L’entraînement sur les données Silver réelles n’a pas encore été exécuté**, car la table Hudi réelle `/opt/data-lake/silver/messages` n’est pas encore disponible (aucun modèle officiel n’a donc été entraîné ni évalué).
> - **Les 30 tests ont été exécutés avec succès dans l’image Docker existante contenant `NumPy 2.4.6`**, les fixtures synthétiques restant strictement isolées dans `tests/`.
> - **La reconstruction Docker avec la contrainte `numpy>=1.24.0,<2.0.0` reste en attente** en raison d’un blocage réseau PyPI lors du téléchargement de `pyspark-3.5.1.tar.gz`.
> - **L’intégration streaming Kafka (Phase 4)** n’a pas encore démarré et le connecteur Kafka n’est pas encore activé dans le `Dockerfile` du Module 03.
> - **Aucun fichier des Modules 01, 02 ou 04 n’a été modifié**.

---

## 2. Vérification de conformité avec `02-storage-hudi/docs/integration-contracts.md`

| Point de contrat (`integration-contracts.md`) | Exigence du Module 02 | Implémentation dans `03-spark-ml` | Statut |
|---|---|---|---|
| **Stack Spark / Scala / Hudi** | Spark `3.5.1`, Scala `2.12`, `hudi-spark3.5-bundle_2.12:0.15.0` | `requirements.txt` (`pyspark==3.5.1`), `configs/spark_config.py`, pré-cache `/opt/ivy2` dans `Dockerfile` | **Conforme** |
| **Runtime Python & JVM** | Python `3.11` + OpenJDK `17` + flags `--add-opens` / `--add-exports` | `python:3.11-slim-bookworm` + `openjdk-17-jre-headless` + `JAVA_17_OPENS_OPTIONS` | **Conforme** |
| **Sérialisation & Catalogue Spark** | `KryoSerializer`, `HoodieSparkKryoRegistrar`, `HoodieSparkSessionExtension`, `HoodieCatalog`, `UTC` | Configurés dans `configs/spark_config.py` (`create_spark_session`) | **Conforme** |
| **Variables Spark Master** | `.env.example` nomme `SPARK_MASTER_URL`, Module 02 lit `SPARK_MASTER` | `spark_config.py` accepte `SPARK_MASTER` **et** `SPARK_MASTER_URL` en fallback | **Conforme** |
| **Chemin Silver & Table** | `HUDI_SILVER_BASE_PATH` (`/opt/data-lake/silver/messages`), table `silver_messages` (`COPY_ON_WRITE`, Parquet) | `configs/ml_config.py` résout `HUDI_SILVER_BASE_PATH` puis `<DATA_LAKE_ROOT>/silver/messages` (`/opt/data-lake`) | **Conforme** |
| **Schéma `SILVER_SCHEMA`** | 13 colonnes exactes (`message_id` .. `silver_processed_at`) | `EXPECTED_SILVER_SCHEMA` dans `configs/ml_config.py` + `inspect_silver_schema` dans `batch_training/data_loader.py` | **Conforme** |
| **Règle d’entraînement supervisé** | Filtrage strict `is_labeled = true` et `label IS NOT NULL` (`spam` / `ham` uniquement ; jamais Enron `NULL`) | `filter_labeled_silver` impose `is_labeled == True`, `label IS NOT NULL`, `lower(trim(label)) IN ('spam', 'ham')` et `text` non vide | **Conforme** |
| **Isolation de `gold_message_statistics`** | `02-storage-hudi` possède `gold/message_statistics` et la valide dans `validate_storage.py` | Les prédictions ML ciblent une table distincte `gold/ml_predictions` (`gold_ml_predictions`), testée sans collision | **Conforme** |

---

## 3. Interfaces inter-modules (Module 02 ↔ Module 03 ↔ Module 04)

### 3.1 Interface amont (`02-storage-hudi` → `03-spark-ml`)
- **Point de montage partagé** :
  - `02-storage-hudi/docker-compose.storage.yml` monte `.:/workspace/02-storage-hudi` (`DATA_LAKE_ROOT=/workspace/02-storage-hudi/data-lake`).
  - `03-spark-ml/docker-compose.ml.yml` monte `../02-storage-hudi/data-lake:/opt/data-lake` (`DATA_LAKE_ROOT=/opt/data-lake`, `HUDI_SILVER_BASE_PATH=/opt/data-lake/silver/messages`).
  - Les deux modules pointent donc vers le même répertoire hôte `02-storage-hudi/data-lake/`, et partageront directement `/opt/data-lake` dans le futur `docker-compose.yml` racine.
- **Mode de lecture** : snapshot (`spark.read.format("hudi").load(silver_base_path)`) et lecture incrémentale (`hoodie.datasource.query.type=incremental`) via `batch_training/data_loader.py`.
- **Particularité Hudi vérifiée** : avec `hive_style_partitioning=true` sur `source`, Spark/Hudi place la colonne de partition `source` en fin de DataFrame à la lecture Parquet. `inspect_silver_schema` vérifie l’ensemble des 13 colonnes et leurs types exacts indépendamment de cet ordre.

### 3.2 Interface aval (`03-spark-ml` → `04-orchestration-dashboard`)
- **Destination Gold des prédictions** : `/opt/data-lake/gold/ml_predictions` (`gold_ml_predictions`), table Apache Hudi `COPY_ON_WRITE`, format `PARQUET`, `hive_style_partitioning=true`, `recordKey=message_id` (`GLOBAL_SIMPLE`), `precombineKey=ingestion_time`, `partitionPath=source`.
- **Alignement strict des colonnes partagées** : `source` (`StringType`, `nullable=False`, valeurs dans `VALID_SOURCES`) et `label` (`StringType`, `nullable=True`, valeurs `"spam"`, `"ham"` ou `NULL`), sans renommage ni colonne inventée.
- **Artefacts d’évaluation pour Airflow / Superset** : `models/spam_classifier_pipeline` (`PipelineModel` Spark) et `models/metrics.json` (Accuracy, Precision, Recall, F1, matrice de confusion, ROC-AUC).

---

## 4. Prérequis nécessaires pour exécuter la Phase 3 (Entraînement réel)

Avant de lancer la Phase 3 sur les données réelles :

1. **Intégration Git des modules amont** :
   - Fusionner `origin/feature/storage` (Module 02 complet) et le Module `01-ingestion-kafka` fonctionnel dans `develop`.
   - Harmoniser la branche du Module 03 (`feature/module-03-spark-ml` / `feature/spark-ml`) avec `develop`.
2. **Disponibilité des jeux de données réels** :
   - Déposer les jeux de données bruts (*SMS Spam Collection* et *Enron Email Dataset*) dans `01-ingestion-kafka/datasets/`.
3. **Exécution de la chaîne amont vers le Data Lake partagé** :
   - Démarrer Kafka et produire les messages réels du Module 01 sur le topic **`messages`** (format conforme à `docs/schemas/message_schema.json`).
   - Exécuter le Module 02 (`kafka_to_bronze` → `bronze_to_silver` → `validate_storage`) afin que **`/opt/data-lake/silver/messages`** existe, contienne `.hoodie/hoodie.properties` et passe `validate_storage` (`PASS`).
4. **Harmonisation Docker / `.env` d’équipe (lors du passage au `docker-compose.yml` racine)** :
   - Déclarer `DATA_LAKE_ROOT=/opt/data-lake`, `HUDI_SILVER_BASE_PATH=/opt/data-lake/silver/messages`, `HUDI_GOLD_PREDICTIONS_BASE_PATH=/opt/data-lake/gold/ml_predictions`, `SPARK_CHECKPOINT_DIR=/opt/data-lake/checkpoints/spark_ml_streaming` (volume persistant, pas `/tmp`).
   - Résoudre le conflit du port `8080` dans `.env.example` (Spark Master UI `8080` vs Airflow `8082`).

---

## 5. Commandes exactes d’exécution pour la Phase 3

Une fois `/opt/data-lake/silver/messages` alimenté par les Modules 01 et 02 :

```powershell
# 1. Construire l'image Docker du Module 03 (Python 3.11 + Java 17 + Spark 3.5.1 + Hudi 0.15.0)
docker compose -f 03-spark-ml/docker-compose.ml.yml build spark-ml

# 2. Vérifier les tests unitaires et contrats Hudi (30/30)
docker compose -f 03-spark-ml/docker-compose.ml.yml run --rm spark-ml pytest -v -rs -o cache_dir=/tmp/pytest_cache tests/

# 3. Exécuter l'exploration sur les données Silver réelles (schéma, classes, manquants, anomalies, doublons texte)
docker compose -f 03-spark-ml/docker-compose.ml.yml run --rm spark-ml python3 -m batch_training.explore_silver

# 4. Lancer l'entraînement et l'évaluation (Naive Bayes vs Logistic Regression, déduplication texte anti-fuite activée)
docker compose -f 03-spark-ml/docker-compose.ml.yml run --rm spark-ml python3 -m batch_training.train_evaluate
```

*(Option de `train_evaluate` : `--train-ratio 0.8 --seed 42` ; ajouter `--no-deduplicate-text` uniquement si l’on souhaite désactiver la déduplication exacte sur `prepared_text` avant le split Train/Test.)*

---

## 6. Inventaire des fichiers à intégrer dans la branche principale

Les fichiers suivants, situés exclusivement dans `03-spark-ml/`, doivent être intégrés dans `develop` / `main` :

| Fichier | Statut Git | Rôle |
|---|---|---|
| `03-spark-ml/Dockerfile` | Nouveau | Image `python:3.11-slim-bookworm` + OpenJDK 17 + pré-cache Ivy2 Hudi 0.15.0 |
| `03-spark-ml/docker-compose.ml.yml` | Nouveau | Service autonome `spark-ml` monté sur `/opt/data-lake` |
| `03-spark-ml/README.md` | Modifié | Documentation technique, commandes, stratégie de déduplication et avancement |
| `03-spark-ml/requirements.txt` | Modifié | Dépendances verrouillées (`pyspark==3.5.1`, etc.) |
| `03-spark-ml/configs/__init__.py` | Nouveau | Package de configuration |
| `03-spark-ml/configs/spark_config.py` | Nouveau | Factory `SparkSession` Spark 3.5.1 + Hudi 0.15.0 + Java 17 + Kryo + UTC |
| `03-spark-ml/configs/ml_config.py` | Nouveau | Chemins Medallion, `EXPECTED_SILVER_SCHEMA`, `GOLD_PREDICTIONS_SCHEMA`, options Hudi Gold |
| `03-spark-ml/batch_training/__init__.py` | Nouveau | Package batch exploration & ML |
| `03-spark-ml/batch_training/data_loader.py` | Nouveau | Lecture Hudi (`snapshot`/`incremental`), inspection schéma, filtrage `is_labeled` / `spam` / `ham` |
| `03-spark-ml/batch_training/explore_silver.py` | Nouveau | Script Phase 1 : exploration Silver, distributions, valeurs manquantes, anomalies |
| `03-spark-ml/batch_training/feature_pipeline.py` | Nouveau | Pipeline NLP (`Tokenizer`/`RegexTokenizer`, `StopWordsRemover`, `CountVectorizer`/`HashingTF`, `IDF`) et classifieurs |
| `03-spark-ml/batch_training/train_evaluate.py` | Nouveau | Déduplication anti-fuite, split stratifié, métriques, sélection et sauvegarde `PipelineModel` |
| `03-spark-ml/streaming_inference/__init__.py` | Nouveau | Package inférence |
| `03-spark-ml/streaming_inference/predictor.py` | Nouveau | Validation contrat Module 02, scoring nouveaux messages, écriture Hudi `gold/ml_predictions` |
| `03-spark-ml/tests/__init__.py` | Nouveau | Package de tests |
| `03-spark-ml/tests/conftest.py` | Nouveau | Fixture SparkSession unique (Hudi 0.15.0) et helpers Hudi `tmp_path` |
| `03-spark-ml/tests/test_configs.py` | Nouveau | 2 tests configuration Spark (`include_kafka=False` par défaut) et checkpoints persistants |
| `03-spark-ml/tests/test_data_loader.py` | Nouveau | 3 tests lecture Hudi, schéma et filtrage strict |
| `03-spark-ml/tests/test_explore_silver.py` | Nouveau | 1 test rapport d’exploration complet |
| `03-spark-ml/tests/test_feature_pipeline.py` | Nouveau | 8 tests pipelines NLP, `NaiveBayes` et `LogisticRegression` (dont `fit()`/`transform()` isolés) |
| `03-spark-ml/tests/test_gold_predictions_contract.py` | Nouveau | 1 test contrat Hudi `gold/ml_predictions` |
| `03-spark-ml/tests/test_predictor.py` | Nouveau | 6 tests alignement `label`/`source`, timestamps ISO 8601, `NULL`, `vector_to_array` et formatage `GOLD_PREDICTIONS_SCHEMA` |
| `03-spark-ml/tests/test_train_evaluate.py` | Nouveau | 9 tests déduplication, validation 2 classes (`spam`/`ham`), split, métriques, sauvegarde/rechargement et garde-fous |

> **Exclusions Git conservées** : `03-spark-ml/models/` (à l’exception de `.gitkeep`), les données `/opt/data-lake` et les checkpoints restent exclus du versionnement via `.gitignore`.
