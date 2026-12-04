# Module 02 : Data Lake & Lakehouse Apache Hudi (`02-storage-hudi`)

- **Responsable : Étudiante 2**
- **Branche Git : `feature/storage`**
- **Projet : `IL-15-SPAM-DETECTION` (Master 2 Ingénierie Logicielle)**

---

## 1. Présentation et objectifs du module

Ce module implémente la couche de **stockage transactionnel (Lakehouse)** du projet `IL-15-SPAM-DETECTION` avec **Apache Hudi** au format **Apache Parquet**.

Il consomme en continu les messages bruts (SMS et e-mails) depuis le topic Apache Kafka `messages` et les organise selon une **architecture Medallion à trois couches** :

1. **Bronze (`bronze_messages`)** : persistance fidèle des données brutes + métadonnées Kafka.
2. **Silver (`silver_messages`)** : nettoyage, normalisation, typage strict, déduplication et contrôle qualité.
3. **Gold (`gold_message_statistics`)** : agrégations statistiques descriptives et indicateurs de qualité quotidiens.

---

## 2. Rôle du Data Lake dans le projet `IL-15-SPAM-DETECTION`

| Module | Rôle dans le pipeline | Interaction avec `02-storage-hudi` |
|---|---|---|
| **`01-ingestion-kafka`** (Étudiante 1) | Produit les messages SMS/Enron validés sur le topic Kafka `messages` | **Amont** : fournit les événements JSON conformes à [`docs/schemas/message_schema.json`](../docs/schemas/message_schema.json) |
| **`02-storage-hudi`** (Étudiante 2) | Ingère, nettoie, stocke en ACID/Parquet et agrège en Medallion | **Cœur stockage** : produit `bronze_messages`, `silver_messages`, `gold_message_statistics` |
| **`03-spark-ml`** (Étudiante 3) | Entraîne les modèles MLlib et réalise l’inférence streaming | **Aval** : lit `silver_messages` (`WHERE is_labeled = true`) pour l’entraînement |
| **`04-orchestration-dashboard`** (Étudiante 4) | Orchestre avec Airflow et visualise avec Superset | **Aval** : orchestre les jobs Silver/Gold/Clean/Validation et lit `gold_message_statistics` |

---

## 3. Architecture Medallion : Bronze, Silver et Gold

- **Bronze (`bronze_messages`)** : conserve la donnée brute exacte (`STRING`) ainsi que `raw_payload`, `kafka_topic`, `kafka_partition`, `kafka_offset` et `bronze_ingested_at`. Aucune donnée valide n’est modifiée ou perdue.
- **Silver (`silver_messages`)** : nettoie les espaces superflus, convertit les chaînes vides des champs optionnels en `NULL`, standardise `source`, parse `event_time` et `ingestion_time` en `TIMESTAMP`, déduplique par `message_id`, enrichit avec `text_length`, `is_labeled`, `ingestion_date`, `silver_processed_at`, et **n’invente jamais de label** (`label` reste `NULL` s’il est absent ou inconnu).
- **Gold (`gold_message_statistics`)** : agrège `silver_messages` par `(stat_date, source, label_category)` avec `label_category ∈ {"spam", "ham", "unlabeled"}`. Ces statistiques sont **purement descriptives et liées à la qualité des données** ; elles ne représentent pas les prédictions du modèle ML de l’Étudiante 3.

---

## 4. Technologies utilisées et versions exactes

L’environnement local Windows 11 disposant de **Java 21** et **Python 3.14.4** (incompatibles avec PySpark 3.5.1 et Hudi 0.15.0), le module s’exécute dans un **conteneur Docker Linux isolé** :

| Composant | Version exacte vérifiée | Justification |
|---|---|---|
| **Image de base Docker** | `python:3.11-slim-bookworm` | Python 3.11 compatible PySpark 3.5.1 |
| **Python** | `3.11.18` | Aligné avec les prérequis du projet (`3.10+`) |
| **Java (JVM)** | OpenJDK `17.0.21.1` (`--add-opens` activés) | Compatible Spark 3.5.1 ; accès internes JDK ouverts pour Hudi |
| **Apache Spark / PySpark** | `3.5.1` (`Scala 2.12.18`) | Aligné avec `03-spark-ml/requirements.txt` (`pyspark>=3.5.0`) |
| **Apache Hudi** | `0.15.0` (`org.apache.hudi:hudi-spark3.5-bundle_2.12:0.15.0`) | Bundle officiel pour Spark 3.5 / Scala 2.12 |
| **Connecteur Spark–Kafka** | `org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1` | Version exacte Spark 3.5.1 |
| **Broker Kafka (tests)** | `apache/kafka:3.7.1` (KRaft, sans Zookeeper) | Compatible `confluent-kafka>=2.3.0` et Spark 3.5.1 |
| **Validation / Tests** | `jsonschema>=4.21.0`, `pytest 9.2.0`, `python-dotenv>=1.0.0` | Contrôle de contrat et suite de tests isolés |

---

## 5. Architecture technique et flux des données

```text
Topic Kafka "messages"
        │
        ▼  [Spark Structured Streaming + Checkpoints]
scripts/kafka_to_bronze.py  (foreachBatch)
        ├──► Payloads invalides ──► DLQ Bronze (data-lake/dlq/bronze/batch_<id>/)
        └──► Messages valides   ──► [BRONZE] bronze_messages (Hudi COW, Parquet)
                                         │
                                         ▼  [Batch / Incrémental]
                               scripts/bronze_to_silver.py
                                         ├──► Rejets qualité ──► DLQ Silver (data-lake/dlq/silver/run_<ts>/)
                                         └──► Données propres ─► [SILVER] silver_messages (Hudi COW)
                                                                       │
                                                                       ▼
                                                             scripts/silver_to_gold.py
                                                                       │
                                                                       ▼
                                                                 [GOLD] gold_message_statistics (Hudi COW)
```

---

## 6. Structure des dossiers et fichiers

```text
02-storage-hudi/
├── README.md                          # Documentation du module (ce fichier)
├── Dockerfile                         # Image Python 3.11 + OpenJDK 17 + PySpark 3.5.1 + JARs Hudi/Kafka préchargés
├── docker-compose.storage.yml         # Stack autonome (kafka + hudi-spark) sans modifier la racine
├── requirements.txt                   # Dépendances Python du module
├── configs/
│   ├── __init__.py
│   ├── spark_config.py                # Factory SparkSession (Kryo, HoodieCatalog, Java 17 --add-opens)
│   └── storage_config.py              # Chemins Medallion, schémas PySpark, options Hudi par couche
├── scripts/
│   ├── __init__.py
│   ├── hudi_operations.py             # Primitives Hudi (INSERT, UPSERT, Time Travel, Incremental, Clean, Metadata)
│   ├── kafka_to_bronze.py             # Streaming Kafka -> Bronze + DLQ + Checkpoints
│   ├── bronze_to_silver.py            # Nettoyage, normalisation, typage, déduplication -> Silver + DLQ
│   ├── silver_to_gold.py              # Agrégations descriptives & qualité -> Gold
│   └── validate_storage.py            # Validation de schéma, intégrité et cohérence inter-couches
├── tests/
│   ├── conftest.py                    # SparkSession partagée (Hudi + Kafka) pour la suite pytest
│   ├── test_hudi_operations.py        # 6 tests (INSERT, UPSERT/Precombine, Time Travel, Incremental, Metadata, Clean)
│   ├── test_kafka_to_bronze.py        # 3 tests (Validation JSON, Streaming Kafka+DLQ, Panne+Reprise checkpoint)
│   ├── test_bronze_to_silver.py       # 8 tests (Nettoyage, dates, dédup, labels null, DLQ, schéma, idempotence)
│   ├── test_silver_to_gold.py         # 4 tests (Agrégats vérifiés à la main, unlabeled, stat_id, schéma)
│   ├── test_validate_storage.py       # 7 tests (Tables absentes, pipeline sain, doublons, nulls, incohérences, CLI)
│   └── test_module_interfaces.py      # 2 tests (Unicité cross-partition GLOBAL_SIMPLE, contrats Modules 01/03/04)
├── docs/
│   ├── test-report.md                 # Rapport consolidé des 30 tests exécutés
│   └── guide-soutenance.md            # Guide pédagogique complet et Q/R jury
└── data-lake/                         # Stockage local ignoré par Git (.gitignore)
    └── .gitkeep
```

---

## 7. Schémas des trois tables

### Table 1 : `bronze_messages` (`COPY_ON_WRITE`, Parquet)
- **Clés Hudi** : `recordKey = message_id`, `precombineKey = ingestion_time`, `partitionPath = source`
- **Colonnes** :
  - Champs du contrat (`STRING`) : `message_id`, `source`, `sender`, `recipient`, `subject`, `text`, `label`, `event_time`, `ingestion_time`.
  - Colonnes techniques ajoutées : `raw_payload` (`STRING`), `kafka_topic` (`STRING`), `kafka_partition` (`INT`), `kafka_offset` (`LONG`), `bronze_ingested_at` (`TIMESTAMP`).

### Table 2 : `silver_messages` (`COPY_ON_WRITE`, Parquet)
- **Clés Hudi** : `recordKey = message_id`, `precombineKey = ingestion_time`, `partitionPath = source`
- **Colonnes (`SILVER_SCHEMA`)** :

| Colonne | Type Spark | Nullable | Description |
|---|---|---|---|
| `message_id` | `STRING` | Non | Identifiant nettoyé (`trim`) |
| `source` | `STRING` | Non | `sms_spam_collection` ou `enron_email_dataset` |
| `sender` | `STRING` | Oui | Expéditeur trimmé (`""` → `NULL`) |
| `recipient` | `STRING` | Oui | Destinataire trimmé (`""` → `NULL`) |
| `subject` | `STRING` | Oui | Sujet normalisé (`""` → `NULL`) |
| `text` | `STRING` | Non | Texte normalisé (espaces multiples réduits) |
| `text_length` | `INT` | Non | Longueur du texte nettoyé |
| `label` | `STRING` | Oui | `"spam"`, `"ham"` ou `NULL` (jamais inventé) |
| `is_labeled` | `BOOLEAN` | Non | `true` si `label IS NOT NULL` |
| `event_time` | `TIMESTAMP` | Oui | Date d’origine parsée (`NULL` si invalide) |
| `ingestion_time` | `TIMESTAMP` | Non | Date d’ingestion Kafka parsée (UTC) |
| `ingestion_date` | `DATE` | Non | Date extraite de `ingestion_time` |
| `silver_processed_at` | `TIMESTAMP` | Non | Horodatage de traitement Silver |

### Table 3 : `gold_message_statistics` (`COPY_ON_WRITE`, Parquet)
- **Clés Hudi** : `recordKey = stat_id`, `precombineKey = computed_at`, `partitionPath = source`
- **Colonnes (`GOLD_SCHEMA`)** :

| Colonne | Type Spark | Nullable | Description |
|---|---|---|---|
| `stat_id` | `STRING` | Non | Clé déterministe `"{stat_date}\|{source}\|{label_category}"` |
| `stat_date` | `STRING` | Non | Jour `YYYY-MM-DD` |
| `source` | `STRING` | Non | Source normalisée |
| `label_category` | `STRING` | Non | `"spam"`, `"ham"` ou `"unlabeled"` |
| `message_count` | `LONG` | Non | Nombre de messages du groupe |
| `total_messages_for_source_date` | `LONG` | Non | Total journalier pour la même source |
| `avg_text_length` | `DOUBLE` | Non | Longueur moyenne arrondie à 2 décimales |
| `missing_event_time_count` | `LONG` | Non | Messages avec `event_time IS NULL` |
| `missing_sender_count` | `LONG` | Non | Messages avec `sender IS NULL` |
| `missing_subject_count` | `LONG` | Non | Messages avec `subject IS NULL` |
| `computed_at` | `TIMESTAMP` | Non | Horodatage du calcul Gold |

---

## 8. Configuration des variables d’environnement

Le module lit automatiquement les variables d’environnement (et charge `.env` à la racine si présent) dans [`configs/storage_config.py`](configs/storage_config.py).

Dans [`docker-compose.storage.yml`](docker-compose.storage.yml), les variables suivantes sont configurées par défaut en cohérence avec [`.env.example`](../.env.example) :

- `DATA_LAKE_ROOT=/workspace/02-storage-hudi/data-lake`
- `KAFKA_INTERNAL_BROKER=kafka:29092` (prioritaire sur `KAFKA_BOOTSTRAP_SERVERS` / `KAFKA_BROKER`)
- `KAFKA_TOPIC_MESSAGES=messages`
- `KAFKA_AUTO_OFFSET_RESET=earliest`
- `HUDI_BASE_PATH=/workspace/02-storage-hudi/data-lake/bronze/messages`
- `HUDI_TABLE_NAME=bronze_messages`
- `HUDI_STORAGE_TYPE=COPY_ON_WRITE`
- `HUDI_RECORD_KEY_FIELD=message_id`
- `HUDI_PARTITION_FIELD=source`
- `HUDI_PRECOMBINE_FIELD=ingestion_time`

Optionnellement, `HUDI_SILVER_BASE_PATH`, `HUDI_GOLD_BASE_PATH`, `HUDI_CLEANER_COMMITS_RETAINED` (défaut `10`), `HUDI_ARCHIVE_MIN_COMMITS` (`20`) et `HUDI_ARCHIVE_MAX_COMMITS` (`30`) permettent d’ajuster les chemins et la rétention.

---

## 9. Installation et démarrage avec Docker (Windows PowerShell)

Depuis la racine du dépôt `IL-15-SPAM-DETECTION` :

```powershell
# 1. Construire l'image Docker hudi-spark (Python 3.11 + OpenJDK 17 + JARs Hudi/Kafka)
docker compose -f 02-storage-hudi/docker-compose.storage.yml build hudi-spark

# 2. Démarrer le broker Kafka de développement/test et attendre qu'il soit Healthy
docker compose -f 02-storage-hudi/docker-compose.storage.yml up -d --wait kafka

# 3. Vérifier l'état des conteneurs
docker compose -f 02-storage-hudi/docker-compose.storage.yml ps
```

---

## 10. Fonctionnement de chaque script Python

- **[`scripts/hudi_operations.py`](scripts/hudi_operations.py)** : primitives génériques Hudi (`table_exists`, `write_hudi_table`, `insert_records`, `upsert_records`, `read_hudi_table`, `read_time_travel`, `read_incremental`, `list_commits`, `list_cleans`, `count_parquet_files`, `get_table_metadata`, `clean_old_versions`).
- **[`scripts/kafka_to_bronze.py`](scripts/kafka_to_bronze.py)** : ingestion Spark Structured Streaming (`build_kafka_source_df`, `split_valid_and_invalid_bronze`, `process_bronze_batch`, `run_kafka_to_bronze`).
- **[`scripts/bronze_to_silver.py`](scripts/bronze_to_silver.py)** : transformation Bronze → Silver (`_empty_to_null`, `_normalize_text`, `transform_bronze_to_silver`, `run_bronze_to_silver`).
- **[`scripts/silver_to_gold.py`](scripts/silver_to_gold.py)** : agrégation Silver → Gold (`compute_gold_statistics`, `run_silver_to_gold`).
- **[`scripts/validate_storage.py`](scripts/validate_storage.py)** : audit complet des 3 tables, DLQ et checkpoints (`_check_schema`, `_count_dlq_records`, `_inspect_checkpoint`, `validate_all_layers`).

---

## 11. Ingestion Kafka et Spark Structured Streaming

- `build_kafka_source_df` ouvre un flux `spark.readStream.format("kafka")` abonné au topic `messages` avec `startingOffsets=earliest` (au démarrage initial) et `failOnDataLoss=false`.
- `run_kafka_to_bronze` utilise `.writeStream.foreachBatch(...)` avec deux modes :
  - **`--available-now`** (`trigger(availableNow=True)`) : traite tous les messages disponibles puis s’arrête proprement (idéal pour tests ou orchestration Airflow).
  - **Continu** (`trigger(processingTime="5 seconds")`) : écoute le topic en continu.

---

## 12. Gestion des erreurs et des Dead Letter Queues (DLQ)

- **DLQ Bronze (`data-lake/dlq/bronze/batch_<batch_id>/`)** : isole tout message rejeté avec sa `error_reason` (`EMPTY_PAYLOAD`, `MALFORMED_JSON`, `MISSING_MESSAGE_ID`, `INVALID_OR_MISSING_SOURCE`, `MISSING_TEXT`, `MISSING_INGESTION_TIME`), les métadonnées Kafka et `detected_at`. L’écriture en mode `overwrite` par `batch_id` garantit l’absence de doublons en DLQ si Spark rejoue un micro-batch.
- **DLQ Silver (`data-lake/dlq/silver/run_<timestamp>/`)** : isole les lignes Bronze non conformes aux exigences Silver (`MISSING_OR_EMPTY_MESSAGE_ID`, `INVALID_OR_MISSING_SOURCE`, `EMPTY_TEXT_AFTER_CLEANING`, `INVALID_INGESTION_TIME`).
- Les journaux détaillés sont écrits dans `data-lake/logs/*.log`.

---

## 13. Fonctionnement d’Apache Hudi : COW, UPSERT, Record Key, Precombine Key

- **Type de table `COPY_ON_WRITE` (`COW`)** : chaque écriture produit directement des fichiers Parquet consolidés (pas de delta logs `.log.*` comme en `MERGE_ON_READ`). Ainsi, la **Compaction** ne s’applique pas à COW ; la maintenance repose sur le **Cleaning** (`CALL run_clean`, `KEEP_LATEST_COMMITS`, rétention par défaut à `10` commits).
- **Opérations `INSERT` et `UPSERT`** : `upsert` met à jour un enregistrement existant si son `recordKey` (`message_id`) existe déjà, ou l’insère sinon.
- **Unicité globale (`GLOBAL_SIMPLE`)** : `hoodie.index.type=GLOBAL_SIMPLE` avec `hoodie.simple.index.update.partition.path=true` garantit qu’un `message_id` reste unique même s’il réapparaît avec une `source` différente.
- **Gestion des versions (`DefaultHoodieRecordPayload`)** : avec `hoodie.payload.ordering.field=ingestion_time`, une écriture ayant un `ingestion_time` plus ancien ne peut pas écraser une version plus récente déjà commitée.

---

## 14. Checkpoints et reprise après interruption

- Spark Structured Streaming stocke les offsets planifiés dans `checkpoints/kafka_to_bronze/offsets/` et les lots validés dans `commits/`.
- **Sémantique honnête** : `foreachBatch` offre une garantie **At-Least-Once** (et non *Exactly-Once* de bout en bout). Si une panne survient entre le commit Hudi et le commit du checkpoint Spark, Spark rejoue le micro-batch au redémarrage ; grâce à l’`upsert` Hudi sur `message_id` et à l’écriture DLQ par `batch_<id>` en mode `overwrite`, le rejeu est **idempotent** sur l’état des données et de la DLQ.

---

## 15. Time Travel et Incremental Read

```powershell
# Lister les commits Hudi d'une table
docker compose -f 02-storage-hudi/docker-compose.storage.yml run --rm hudi-spark python3 -m scripts.hudi_operations --layer bronze --action commits

# Lire l'état historique à un instant donné (Time Travel : as.of.instant)
docker compose -f 02-storage-hudi/docker-compose.storage.yml run --rm hudi-spark python3 -m scripts.hudi_operations --layer bronze --action time-travel --instant <INSTANT_COMMIT>

# Lire uniquement les modifications depuis un instant donné (Incremental Read)
docker compose -f 02-storage-hudi/docker-compose.storage.yml run --rm hudi-spark python3 -m scripts.hudi_operations --layer bronze --action incremental --instant <INSTANT_COMMIT>

# Inspecter les métadonnées ou nettoyer les anciens fichiers Parquet
docker compose -f 02-storage-hudi/docker-compose.storage.yml run --rm hudi-spark python3 -m scripts.hudi_operations --layer bronze --action metadata
docker compose -f 02-storage-hudi/docker-compose.storage.yml run --rm hudi-spark python3 -m scripts.hudi_operations --layer bronze --action clean --commits-retained 5
```

---

## 16. Commandes d’exécution de Bronze, Silver et Gold

```powershell
# 1. Kafka -> Bronze (lot disponible puis arrêt propre)
docker compose -f 02-storage-hudi/docker-compose.storage.yml run --rm hudi-spark python3 -m scripts.kafka_to_bronze --available-now

# (Optionnel) Mode streaming continu
docker compose -f 02-storage-hudi/docker-compose.storage.yml run --rm hudi-spark python3 -m scripts.kafka_to_bronze --processing-time "5 seconds"

# 2. Bronze -> Silver
docker compose -f 02-storage-hudi/docker-compose.storage.yml run --rm hudi-spark python3 -m scripts.bronze_to_silver

# 3. Silver -> Gold
docker compose -f 02-storage-hudi/docker-compose.storage.yml run --rm hudi-spark python3 -m scripts.silver_to_gold
```

---

## 17. Validation avec `validate_storage.py`

```powershell
# Validation complète (retourne code 0 si PASS, 1 si FAIL)
docker compose -f 02-storage-hudi/docker-compose.storage.yml run --rm hudi-spark python3 -m scripts.validate_storage

# Validation partielle (tolère les couches non encore initialisées)
docker compose -f 02-storage-hudi/docker-compose.storage.yml run --rm hudi-spark python3 -m scripts.validate_storage --allow-partial
```

---

## 18. Exécution des tests `pytest`

Tous les tests utilisent la fixture `tmp_path` : aucune donnée n’est écrite dans `02-storage-hudi/data-lake/`.

```powershell
# S'assurer que Kafka est démarré
docker compose -f 02-storage-hudi/docker-compose.storage.yml up -d --wait kafka

# Exécuter toute la suite de tests (cache pytest placé dans /tmp)
docker compose -f 02-storage-hudi/docker-compose.storage.yml run --rm hudi-spark pytest -v -o cache_dir=/tmp/pytest_cache tests/
```

---

## 19. Résultats réels des 30 tests

Exécution vérifiée dans Docker (`Command exited with code 0`) — détail complet dans [`docs/test-report.md`](docs/test-report.md) :

- **`30 passed, 0 failed, 0 skipped`** en `326.50s` (`0:05:26`) :
  - `tests/test_bronze_to_silver.py` : 8/8 `PASSED`
  - `tests/test_hudi_operations.py` : 6/6 `PASSED`
  - `tests/test_kafka_to_bronze.py` : 3/3 `PASSED`
  - `tests/test_module_interfaces.py` : 2/2 `PASSED`
  - `tests/test_silver_to_gold.py` : 4/4 `PASSED`
  - `tests/test_validate_storage.py` : 7/7 `PASSED`

---

## 20. Limites connues et intégration avec les autres modules

- **Exécution locale Spark** : validée en mode `local[*]` dans Docker (non encore déployée sur cluster multi-workers ni via le `docker-compose.yml` racine).
- **Intégration équipe** : les contrats d’interface avec `01-ingestion-kafka`, `03-spark-ml` et `04-orchestration-dashboard` sont testés côté `02-storage-hudi`, mais l’exécution bout-en-bout avec les implémentations des trois autres étudiantes reste à valider lors de la phase d’intégration commune sur `develop`.
- **Guide oral et technique** : consulter [`docs/guide-soutenance.md`](docs/guide-soutenance.md) pour la préparation complète à la soutenance.
