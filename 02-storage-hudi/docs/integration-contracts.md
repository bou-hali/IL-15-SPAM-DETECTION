# Contrats d’Interface & Préparation de l’Intégration — Module `02-storage-hudi`

**Projet** : `IL-15-SPAM-DETECTION`  
**Module** : `02-storage-hudi` (Étudiante 2 — Data Lake & Lakehouse Apache Hudi)  
**Branche Git** : `feature/storage`  
**Source de vérité** : [`docs/schemas/message_schema.json`](../../docs/schemas/message_schema.json), [`configs/storage_config.py`](../configs/storage_config.py), [`configs/spark_config.py`](../configs/spark_config.py), [`docker-compose.storage.yml`](../docker-compose.storage.yml) et les 5 scripts de `02-storage-hudi/scripts/`.

> **Note importante** : l’intégration complète de l’équipe n’est **pas encore validée**, car les modules `01-ingestion-kafka`, `03-spark-ml`, `04-orchestration-dashboard` et le [`docker-compose.yml`](../../docker-compose.yml) racine sont encore à l’état de squelette. Ce document prépare tous les contrats, paramètres et points de décision collective.

---

## 1. Contrats d’interface détaillés

### 1.1 Module 01 — Ingestion Kafka (`01-ingestion-kafka` → `02-storage-hudi`)

| Paramètre | Contrat côté `02-storage-hudi` | Source de vérité |
|---|---|---|
| **Topic Kafka** | `messages` (`KAFKA_TOPIC_MESSAGES`) | [`.env.example`](../../.env.example), `storage_config.py` |
| **Format des messages** | JSON UTF-8 dans la colonne Kafka `value` | `kafka_to_bronze.py` (`build_kafka_source_df`) |
| **Champs obligatoires non vides en Bronze** | `message_id`, `source` (`sms_spam_collection` ou `enron_email_dataset`, insensible à la casse en Bronze, normalisé en Silver), `text`, `ingestion_time` | `kafka_to_bronze.py` (`split_valid_and_invalid_bronze`) |
| **Champs facultatifs / nullables** | `sender`, `recipient`, `subject`, `label`, `event_time` | `BRONZE_MESSAGE_JSON_SCHEMA` |
| **Gestion des labels `null`** | Conservés `null` en Bronze et en Silver (`is_labeled=false`), catégorisés `"unlabeled"` en Gold. Aucun label `spam`/`ham` n’est jamais inventé. | `bronze_to_silver.py`, `silver_to_gold.py` |
| **Encodage et format des dates** | Chaînes UTC ISO 8601 (ex. `2026-11-21T21:10:00Z`) ; Spark configuré avec `spark.sql.session.timeZone=UTC`. | `spark_config.py`, `docs/schemas/message_schema.md` |
| **Métadonnées Kafka stockées en Bronze** | `raw_payload` (JSON brut), `kafka_topic`, `kafka_partition`, `kafka_offset`, `bronze_ingested_at` | `kafka_to_bronze.py` |
| **Comportement en cas de message invalide** | Routage vers la DLQ Bronze (`data-lake/dlq/bronze/batch_<batch_id>/`, mode `overwrite`) avec `error_reason` (`EMPTY_PAYLOAD`, `MALFORMED_JSON`, `MISSING_MESSAGE_ID`, `INVALID_OR_MISSING_SOURCE`, `MISSING_TEXT`, `MISSING_INGESTION_TIME`) + log `WARNING` sans interrompre le streaming. | `kafka_to_bronze.py` (`process_bronze_batch`) |

#### Comparaison entre [`docs/schemas/message_schema.json`](../../docs/schemas/message_schema.json) et `kafka_to_bronze.py`
1. **Clés requises vs clés omises** : `message_schema.json` exige la présence des 9 clés dans le JSON (`sender`, `recipient`, `subject`, `label`, `event_time` pouvant valoir `null`), alors que `from_json` en Spark traite une clé facultative omise comme `NULL`.
2. **`additionalProperties: false`** : `message_schema.json` interdit les propriétés supplémentaires ; en Bronze, `from_json` ignore les champs inconnus tout en conservant le message complet dans `raw_payload`.
3. **Format `date-time` et `enum` de `label`** : Bronze conserve `event_time`, `ingestion_time` et `label` en `STRING` brut pour éviter toute perte d’information à l’ingestion ; le typage strict `TIMESTAMP` et le rejet `INVALID_INGESTION_TIME` ou la mise à `NULL` d’un `event_time`/`label` invalide sont effectués en **Silver (`bronze_to_silver.py`)**.
- **Recommandation** : le Module 01 doit valider strictement avec Pydantic / `message_schema.json` *avant* publication dans Kafka ; le Module 02 garantit une seconde ligne de défense (DLQ Bronze + DLQ Silver).

---

### 1.2 Module 03 — Spark ML (`02-storage-hudi` → `03-spark-ml`)

| Paramètre | Valeur réelle implémentée | Notes pour l’Étudiante 3 |
|---|---|---|
| **Chemin de la table Silver** | `HUDI_SILVER_BASE_PATH` (défaut conteneur : `/opt/data-lake/silver/messages` ou `/workspace/02-storage-hudi/data-lake/silver/messages`) | Paramétrable via `DATA_LAKE_ROOT` ou `HUDI_SILVER_BASE_PATH` |
| **Nom de la table Hudi** | `silver_messages` (`HUDI_SILVER_TABLE_NAME`) | Type `COPY_ON_WRITE`, format `PARQUET`, partitionnement Hive `source=...` |
| **Mode de lecture recommandé** | `spark.read.format("hudi").load(silver_base_path)` (snapshot batch pour ré-entraînement) ou lecture incrémentale via `read_incremental` | Nécessite le bundle `hudi-spark3.5-bundle_2.12:0.15.0` et `KryoSerializer` |
| **Règle d’entraînement supervisé** | **Obligatoire** : filtrer `WHERE is_labeled = true` (équivalent à `label IS NOT NULL`) | **Les messages non étiquetés (`label IS NULL`, ex. Enron) ne doivent jamais être utilisés comme exemples supervisés.** |
| **Valeurs possibles de `label`** | `"spam"`, `"ham"`, ou `NULL` | Normalisées en minuscules dans `silver_messages` |
| **Champs utiles à l’entraînement** | `message_id`, `source`, `subject`, `text`, `text_length`, `label`, `is_labeled`, `ingestion_time` | `text` est déjà trimmé et normalisé (espaces multiples réduits) |

#### Schéma réel de `SILVER_SCHEMA` ([`configs/storage_config.py`](../configs/storage_config.py))
| Colonne | Type Spark | Nullable | Description |
|---|---|---|---|
| `message_id` | `StringType` | `False` | Identifiant unique global (`GLOBAL_SIMPLE`) |
| `source` | `StringType` | `False` | `sms_spam_collection` ou `enron_email_dataset` |
| `sender` | `StringType` | `True` | Expéditeur nettoyé (`NULL` si vide) |
| `recipient` | `StringType` | `True` | Destinataire nettoyé (`NULL` si vide) |
| `subject` | `StringType` | `True` | Sujet normalisé (`NULL` si vide / SMS) |
| `text` | `StringType` | `False` | Contenu textuel nettoyé |
| `text_length` | `IntegerType` | `False` | Longueur exacte de `text` |
| `label` | `StringType` | `True` | `"spam"`, `"ham"` ou `NULL` |
| `is_labeled` | `BooleanType` | `False` | `true` si `label IS NOT NULL` |
| `event_time` | `TimestampType` | `True` | Date d’origine UTC (`NULL` si absente ou invalide) |
| `ingestion_time` | `TimestampType` | `False` | Date d’ingestion Kafka UTC |
| `ingestion_date` | `DateType` | `False` | Date extraite de `ingestion_time` |
| `silver_processed_at` | `TimestampType` | `False` | Horodatage de traitement Silver |

---

### 1.3 Module 04 — Orchestration Airflow & Dashboard Superset (`02-storage-hudi` → `04-orchestration-dashboard`)

| Paramètre | Valeur réelle implémentée | Notes pour l’Étudiante 4 |
|---|---|---|
| **Chemin de la table Gold** | `HUDI_GOLD_BASE_PATH` (défaut : `<DATA_LAKE_ROOT>/gold/message_statistics`) | Partitionnée par `source` (Hive style) |
| **Nom de la table** | `gold_message_statistics` (`HUDI_GOLD_TABLE_NAME`) | Type `COPY_ON_WRITE`, format `PARQUET`, `recordKey=stat_id` |
| **Dimensions disponibles** | `stat_date` (`YYYY-MM-DD`), `source`, `label_category` (`"spam"`, `"ham"`, `"unlabeled"`) | Clé composite déterministe `stat_id` |
| **Indicateurs disponibles** | `message_count`, `total_messages_for_source_date`, `avg_text_length`, `missing_event_time_count`, `missing_sender_count`, `missing_subject_count`, `computed_at` | Statistiques descriptives et qualité uniquement (pas de prédictions ML) |
| **Commande de validation** | `python3 -m scripts.validate_storage` (option `--allow-partial` si certaines couches ne sont pas encore initialisées) | Produit un rapport JSON structuré (`status: "PASS" \| "FAIL"`) |
| **Codes de sortie de `validate_storage.py`** | `0` si `status == "PASS"` ; `1` (`sys.exit(1)`) si une vérification obligatoire échoue | Directement exploitable par un `BashOperator` / `DockerOperator` Airflow |

#### Schéma réel de `GOLD_SCHEMA` ([`configs/storage_config.py`](../configs/storage_config.py))
| Colonne | Type Spark | Nullable | Description |
|---|---|---|---|
| `stat_id` | `StringType` | `False` | `"{stat_date}\|{source}\|{label_category}"` |
| `stat_date` | `StringType` | `False` | Jour au format `YYYY-MM-DD` |
| `source` | `StringType` | `False` | `sms_spam_collection` ou `enron_email_dataset` |
| `label_category` | `StringType` | `False` | `"spam"`, `"ham"` ou `"unlabeled"` |
| `message_count` | `LongType` | `False` | Nombre de messages dans le groupe |
| `total_messages_for_source_date` | `LongType` | `False` | Total des messages pour le même couple `(stat_date, source)` |
| `avg_text_length` | `DoubleType` | `False` | Longueur moyenne des messages (arrondie à 2 décimales) |
| `missing_event_time_count` | `LongType` | `False` | Nombre de messages sans `event_time` |
| `missing_sender_count` | `LongType` | `False` | Nombre de messages sans `sender` |
| `missing_subject_count` | `LongType` | `False` | Nombre de messages sans `subject` |
| `computed_at` | `TimestampType` | `False` | Horodatage de calcul |

#### Ordre d’exécution et dépendances des tâches Airflow
1. **Prérequis amont** : le flux `kafka_to_bronze.py` (service streaming continu ou déclenché via `--available-now`) doit avoir créé `bronze_messages`.
2. **Tâche 1** : `python3 -m scripts.bronze_to_silver` (dépend de `bronze_messages`).
3. **Tâche 2** : `python3 -m scripts.silver_to_gold` (dépend de la réussite de `bronze_to_silver`).
4. **Tâche 3** : `python3 -m scripts.validate_storage` (valide Bronze, Silver, Gold, DLQ et checkpoints ; échoue avec code `1` en cas d’anomalie).
5. **Tâche 4 (maintenance périodique)** : `python3 -m scripts.hudi_operations --layer bronze --action clean --commits-retained 10` (et idem pour `silver`/`gold` selon la rétention souhaitée).
6. **Déclenchement aval possible** : ré-entraînement ML (`03-spark-ml`) après validation de `silver_messages`, rafraîchissement des datasets Superset après mise à jour de `gold_message_statistics`.

---

## 2. Paramètres Docker à harmoniser pour le `docker-compose.yml` racine

Analyse comparée entre [`02-storage-hudi/docker-compose.storage.yml`](../docker-compose.storage.yml), [`docker-compose.yml`](../../docker-compose.yml) racine et [`.env.example`](../../.env.example) :

| Élément | Configuration actuelle (`docker-compose.storage.yml`) | Configuration prévue à la racine (`.env.example` / `docker-compose.yml`) | Écart / Décision à prendre en équipe |
|---|---|---|---|
| **Service Kafka** | `kafka` (`apache/kafka:3.7.1`, KRaft), ports `29092` (interne `kafka:29092`) et `9092` (`localhost:9092`) | Commentaires : `zookeeper / kafka-kraft`, port externe `9092`, interne `kafka:29092` | **Compatible** ; confirmer si l’équipe retient KRaft (`apache/kafka:3.7.1`) sans Zookeeper et harmoniser le nom du service (`kafka`). |
| **Service Spark/Hudi** | `hudi-spark` basé sur `02-storage-hudi/Dockerfile` (`local[*]`) | Commentaires : `hudi-deltastreamer` ou container d’ingestion + `spark-master` (`7077`, UI `8080`) + `spark-worker` (`8081`) | **Décision requise** : exécuter le module 02 dans un conteneur dédié `hudi-spark` ou soumettre vers `spark://spark-master:7077` (attention : `spark_config.py` lit `SPARK_MASTER`, pas `SPARK_MASTER_URL`). |
| **Conflit de port UI** | Aucun port exposé par `hudi-spark` | `docker-compose.yml` : `spark-master` UI `8080`, `airflow-webserver` `8082` ; **MAIS `.env.example` indique `AIRFLOW_WEBSERVER_PORT=8080`** | **CONFLIT À RÉSOUDRE** : `8080` est demandé à la fois par Spark Master UI et par `AIRFLOW_WEBSERVER_PORT` dans `.env.example`. Il faut fixer `8082` pour Airflow (ou un autre port libre). |
| **Stockage Data Lake & Volumes** | Montage local `.:/workspace/02-storage-hudi` (`DATA_LAKE_ROOT=/workspace/02-storage-hudi/data-lake`) | `docker-compose.yml` mentionne `minio (ou volume local persistant)` et `.env.example` `HUDI_BASE_PATH=/opt/data-lake/bronze/messages` | **Décision critique** : si un volume partagé `/opt/data-lake` est monté dans les services Spark/Hudi/Airflow, le module 02 est prêt tel quel (`DATA_LAKE_ROOT=/opt/data-lake`). Si l’équipe impose **MinIO S3**, il faudra ajouter les JARs `hadoop-aws` et la conf `fs.s3a.*`. |
| **Checkpoints** | `<DATA_LAKE_ROOT>/checkpoints/kafka_to_bronze` | `.env.example` définit seulement `SPARK_CHECKPOINT_DIR=/tmp/spark-checkpoints/spam-streaming` (module 03) | Les checkpoints Bronze doivent résider sur un **volume persistant** (jamais dans `/tmp` éphémère d’un conteneur) pour survivre aux redémarrages. |
| **Variables d’env manquantes dans `.env.example`** | `HUDI_SILVER_BASE_PATH`, `HUDI_GOLD_BASE_PATH`, `DATA_LAKE_ROOT`, `HUDI_CLEANER_COMMITS_RETAINED` | Uniquement les variables Bronze dans `.env.example` | Compléter `.env.example` collectivement lors de l’intégration avec les chemins Silver et Gold. |
| **Réseau Docker** | `spam-detection-network` (`driver: bridge`) | `spam-detection-network` (`driver: bridge`) | **Compatible** (nom identique). |
| **Dépendances de démarrage (`depends_on`)** | `hudi-spark` autonome (Kafka optionnel pour batch/tests) | `kafka` (`service_healthy`) doit être démarré **avant** `kafka_to_bronze` | Configurer `depends_on: kafka: condition: service_healthy` et création préalable du topic `messages`. |

---

## 3. Tableau récapitulatif d’intégration

| Module fournisseur | Module consommateur | Donnée échangée | Format ou schéma | Emplacement | Dépendances | Statut |
|---|---|---|---|---|---|---|
| `01-ingestion-kafka` | `02-storage-hudi` | Flux de messages SMS & Enron | JSON conforme à [`message_schema.json`](../../docs/schemas/message_schema.json) | Topic Kafka `messages` (`kafka:29092`) | Broker Kafka sain, topic `messages` créé | **À confirmer** (testé côté 02 avec producteurs de test ; code 01 non encore présent) |
| `02-storage-hudi` (Kafka→Bronze) | `02-storage-hudi` (Bronze→Silver) | Messages bruts persistés + métadonnées Kafka | Apache Hudi `COPY_ON_WRITE`, Parquet | `bronze_messages` (`<DATA_LAKE_ROOT>/bronze/messages`) | Topic `messages`, checkpoint persistant | **Prêt** (testé en Docker) |
| `02-storage-hudi` (Bronze→Silver) | `03-spark-ml` | Messages nettoyés, typés et dédupliqués | Apache Hudi `COPY_ON_WRITE`, `SILVER_SCHEMA` | `silver_messages` (`<DATA_LAKE_ROOT>/silver/messages`) | Spark `3.5.1` + `hudi-spark3.5-bundle_2.12:0.15.0` + volume partagé | **À confirmer** (interface Silver prête et testée côté 02 ; code 03 non encore présent) |
| `02-storage-hudi` (Silver→Gold) | `04-orchestration-dashboard` (Superset) | Statistiques descriptives et qualité quotidiennes | Apache Hudi `COPY_ON_WRITE`, `GOLD_SCHEMA` | `gold_message_statistics` (`<DATA_LAKE_ROOT>/gold/message_statistics`) | Moteur SQL capable de lire Hudi/Parquet pour Superset (Spark SQL / Trino / export PostgreSQL) | **Non testé** côté Superset (décision moteur SQL à prendre) |
| `02-storage-hudi` (CLI scripts) | `04-orchestration-dashboard` (Airflow) | Exécution jobs Silver, Gold, Clean, Validation | CLI Python (`scripts.*`), code retour `0` / `1` | Conteneur `hudi-spark` ou `SparkSubmitOperator` | Accès Docker/Spark et variables d’env partagées | **À confirmer** (CLI testée côté 02 ; DAGs 04 non encore présents) |

---

## 4. Analyse des risques d’intégration et solutions proposées

| Catégorie de risque | Risque identifié | Solution proposée (à valider en équipe) |
|---|---|---|
| **Spark & Scala** | Si `03-spark-ml` ou le cluster Docker utilise Spark 3.4.x ou Scala 2.13 au lieu de **Spark 3.5.1 / Scala 2.12**, le bundle `hudi-spark3.5-bundle_2.12:0.15.0` et `spark-sql-kafka-0-10_2.12:3.5.1` seront incompatibles. | Verrouiller collectivement **Spark `3.5.1` + Scala `2.12`** (aligné avec `pyspark>=3.5.0` de `03-spark-ml/requirements.txt`). |
| **Connecteur Kafka** | Divergence entre `spark-sql-kafka-0-10` (3.5.1), `kafka-clients` et le broker Kafka. | Utiliser Kafka `3.7.x` et `spark-sql-kafka-0-10_2.12:3.5.1` (déjà validés ensemble dans Docker). |
| **Java & Python** | Exécution sur Java 21 ou Python 3.14 (Windows hôte) échoue ; Python `3.8` de l’image `apache/spark:3.5.1-python3` est inférieur à `3.10+` requis par Airflow/Pydantic. | Standardiser les conteneurs Spark/Hudi sur **Python `3.11` + OpenJDK `17`** avec les flags `--add-opens` de `spark_config.py`. |
| **Différences de schéma** | Le Module 01 pourrait envoyer des dates non ISO 8601, un champ manquant ou un `label` inattendu. | Validation Pydantic stricte dans le Module 01 + maintien des DLQ Bronze/Silver dans le Module 02. |
| **Variables d’env manquantes** | `.env.example` ne déclare pas `DATA_LAKE_ROOT`, `HUDI_SILVER_BASE_PATH`, `HUDI_GOLD_BASE_PATH`, et nomme `SPARK_MASTER_URL` alors que `spark_config.py` lit `SPARK_MASTER`. | Harmoniser les variables dans `.env.example` lors de l’intégration et mapper `SPARK_MASTER=${SPARK_MASTER_URL:-local[*]}` dans le Compose racine. |
| **Conflits de ports** | Port `8080` utilisé à la fois par `spark-master` UI (`docker-compose.yml`) et `AIRFLOW_WEBSERVER_PORT=8080` (`.env.example`). | Attribuer `8082` à Airflow (comme commenté dans `docker-compose.yml`) et garder `8080` pour Spark Master UI. |
| **Volumes & stockage** | `02-storage-hudi` écrit localement (`/opt/data-lake` ou `./02-storage-hudi/data-lake`), alors que `docker-compose.yml` évoque MinIO. | Monter un volume partagé unique `/opt/data-lake` entre tous les services, ou planifier une tâche dédiée pour configurer MinIO (`s3a://`) pour tous les modules. |
| **Connexion Superset → Gold** | Superset ne lit pas directement des fichiers Parquet/Hudi sur disque sans connecteur SQL (Spark Thrift Server, Trino ou table miroir PostgreSQL). | Décider en équipe du pont SQL entre `gold_message_statistics` et Superset (Spark SQL / Hive / Trino ou export périodique vers PostgreSQL). |
| **Checkpoints & démarrage** | Si le job streaming démarre avant Kafka ou sans volume de checkpoint persistant, il perd son suivi d’offsets ou échoue au lancement. | Utiliser `healthcheck` Kafka + `depends_on: condition: service_healthy` + volume persistant dédié aux checkpoints. |

---

## 5. Commandes d’intégration (vérifiées vs futures)

### A. Commandes déjà testées et vérifiées dans `02-storage-hudi` (Docker autonome)

```powershell
# Construire l'image du module 02
docker compose -f 02-storage-hudi/docker-compose.storage.yml build hudi-spark

# Démarrer le broker Kafka et attendre qu'il soit Healthy
docker compose -f 02-storage-hudi/docker-compose.storage.yml up -d --wait kafka

# Vérifier Kafka (lister les topics depuis le conteneur)
docker compose -f 02-storage-hudi/docker-compose.storage.yml exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:29092 --list

# Lancer la chaîne complète Bronze -> Silver -> Gold -> Validation
docker compose -f 02-storage-hudi/docker-compose.storage.yml run --rm hudi-spark python3 -m scripts.kafka_to_bronze --available-now
docker compose -f 02-storage-hudi/docker-compose.storage.yml run --rm hudi-spark python3 -m scripts.bronze_to_silver
docker compose -f 02-storage-hudi/docker-compose.storage.yml run --rm hudi-spark python3 -m scripts.silver_to_gold
docker compose -f 02-storage-hudi/docker-compose.storage.yml run --rm hudi-spark python3 -m scripts.validate_storage

# Vérifier l'existence et les métadonnées des tables Hudi
docker compose -f 02-storage-hudi/docker-compose.storage.yml run --rm hudi-spark python3 -m scripts.hudi_operations --layer bronze --action metadata
docker compose -f 02-storage-hudi/docker-compose.storage.yml run --rm hudi-spark python3 -m scripts.hudi_operations --layer silver --action metadata
docker compose -f 02-storage-hudi/docker-compose.storage.yml run --rm hudi-spark python3 -m scripts.hudi_operations --layer gold --action metadata

# Exécuter les 30 tests automatisés
docker compose -f 02-storage-hudi/docker-compose.storage.yml run --rm hudi-spark pytest -v -o cache_dir=/tmp/pytest_cache tests/
```

### B. Commandes proposées pour la future intégration globale (non encore testées car le Compose racine est un placeholder)

```powershell
# À exécuter uniquement une fois le docker-compose.yml racine assemblé par l'équipe :
# 1. Copier et adapter l'environnement partagé
cp .env.example .env

# 2. Construire et démarrer l'infrastructure commune
docker compose build
docker compose up -d --wait

# 3. Vérifier Spark + Hudi sur le futur conteneur partagé (exemple de nom de service à confirmer)
docker compose exec hudi-spark python3 -m scripts.validate_storage --allow-partial
```
