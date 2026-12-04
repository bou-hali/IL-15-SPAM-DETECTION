# Guide Pédagogique & Préparation à la Soutenance — Module `02-storage-hudi`

**Master 2 Ingénierie Logicielle — Projet `IL-15-SPAM-DETECTION`**  
**Responsable : Étudiante 2 (Data Lake & Lakehouse Apache Hudi)**

Ce document te permet de comprendre, d’expliquer et de défendre chaque choix technique, chaque ligne de code importante et chaque résultat de test devant le jury.

---

## Chapitre 1 — Comprendre le projet

### 1.1 Problématique du spam
Les organisations reçoivent des volumes importants de messages hétérogènes : SMS courts (souvent non structurés, sans objet) et e-mails d’entreprise (riches en en-têtes : expéditeur, destinataire, objet, date d’émission). Détecter les spams demande :
- de **collecter des flux continus** sans perte de messages ;
- de **conserver un historique fiable et auditable** (données brutes, données nettoyées pour l’entraînement ML, statistiques de suivi) ;
- de **gérer des sources partiellement étiquetées** : le dataset *SMS Spam Collection* possède des labels (`spam`/`ham`), tandis que le dataset *Enron Email Dataset* n’a **pas** d’étiquette par défaut (`label = null`).

### 1.2 Pourquoi utiliser le Big Data ?
Une base SQL classique ou un simple dossier de fichiers CSV atteint vite ses limites :
- **Volume & Vélocité** : ingestion continue de flux temps réel + retraitements batch.
- **Variété** : schémas partiellement renseignés (champs `null`, dates absentes ou mal formatées, espaces parasites, JSON corrompus).
- **Fiabilité** : besoin d’écritures atomiques, de mises à jour (UPSERT) et de déduplication sans verrouiller ou corrompre les lectures analytiques/ML.

### 1.3 Pourquoi Kafka, Spark et Apache Hudi ?
- **Apache Kafka** joue le rôle de **bus d’événements tampon** : il découple les producteurs (Étudiante 1) des consommateurs (Étudiante 2 et Étudiante 3). Si le traitement Spark s’arrête, Kafka conserve les messages dans le topic `messages`.
- **Apache Spark** assure le **traitement distribué** (streaming micro-batch et transformations batch SQL/DataFrame).
- **Apache Hudi** apporte les garanties d’un **Lakehouse ACID** au-dessus de fichiers Parquet : indexation par clé (`recordKey`), mises à jour (`upsert`), déduplication, commits transactionnels (`.hoodie/`), Time Travel et nettoyage automatique.

### 1.4 Rôle précis du module `02-storage-hudi`
Tu es responsable de toute la chaîne de persistance analytique :
1. Consommer le topic Kafka `messages` et isoler les messages corrompus en **Dead Letter Queue (DLQ)**.
2. Construire et maintenir les 3 tables Medallion : `bronze_messages`, `silver_messages` et `gold_message_statistics`.
3. Fournir des primitives Hudi fiables (INSERT, UPSERT, Time Travel, lecture incrémentale, Clean, métadonnées) et un outil de validation automatique (`validate_storage.py`).
4. Livrer des données propres pour l’entraînement MLlib (Étudiante 3) et des agrégats fiables pour Airflow/Superset (Étudiante 4), **sans développer leurs modules**.

---

## Chapitre 2 — Architecture Medallion

### 2.1 Les trois couches : Bronze, Silver, Gold
| Couche | Table Hudi | Rôle principal | Format & Règles |
|---|---|---|---|
| **Bronze** | `bronze_messages` | Archive brute fidèle et traçable | Tous les champs du message en `STRING` + `raw_payload`, `kafka_topic`, `kafka_partition`, `kafka_offset`, `bronze_ingested_at` |
| **Silver** | `silver_messages` | Données nettoyées, typées, dédupliquées | Trim, `""` → `NULL`, normalisation `source`, parsing `TIMESTAMP`/`DATE`, `text_length`, `is_labeled`, **jamais de label inventé** |
| **Gold** | `gold_message_statistics` | Agrégats descriptifs et qualité quotidiens | Groupés par `(stat_date, source, label_category)` avec `spam`, `ham`, `unlabeled` |

### 2.2 Parcours complet d’un message (exemple concret SMS)
Imaginons qu’un producteur envoie sur le topic Kafka `messages` le JSON suivant :
```json
{
  "message_id": "sms-42",
  "source": "  SMS_SPAM_COLLECTION ",
  "sender": " +33601020304 ",
  "recipient": "   ",
  "subject": "",
  "text": "  WIN   a FREE   prize now!! ",
  "label": "SPAM",
  "event_time": null,
  "ingestion_time": "2026-12-01T10:00:00Z"
}
```
1. **Ingestion Kafka → Bronze (`kafka_to_bronze.py`)** :
   - Le JSON est valide et contient les champs obligatoires (`message_id`, `source`, `text`, `ingestion_time`).
   - Il est écrit en `upsert` dans `bronze_messages` tel quel (sans modifier le texte ni `label`), enrichi avec `raw_payload`, `kafka_topic="messages"`, `kafka_partition`, `kafka_offset` et `bronze_ingested_at`.
2. **Transformation Bronze → Silver (`bronze_to_silver.py`)** :
   - `message_id` → `"sms-42"`
   - `source` → `"sms_spam_collection"` (normalisé en minuscules)
   - `sender` → `"+33601020304"`
   - `recipient` et `subject` → `NULL` (chaînes vides converties par `_empty_to_null`)
   - `text` → `"WIN a FREE prize now!!"` (espaces multiples réduits par `_normalize_text`)
   - `text_length` → `22`
   - `label` → `"spam"`, `is_labeled` → `true`
   - `ingestion_time` → `2026-12-01 10:00:00` (`TIMESTAMP`), `ingestion_date` → `2026-12-01` (`DATE`)
3. **Agrégation Silver → Gold (`silver_to_gold.py`)** :
   - Génère la ligne `stat_id = "2026-12-01|sms_spam_collection|spam"` avec `message_count = 1`, `avg_text_length = 22.0`, `missing_event_time_count = 1`, `missing_sender_count = 0`, `missing_subject_count = 1`.

Si à l’étape 1 le payload avait été `"{json-casse"`, `kafka_to_bronze.py` l’aurait routé vers `data-lake/dlq/bronze/batch_<id>/` avec `error_reason = "MALFORMED_JSON"`.  
Si un e-mail Enron avait `label = null` (ou `"unknown"`), Silver aurait strictement conservé `label = NULL`, `is_labeled = false`, et Gold l’aurait classé dans `label_category = "unlabeled"`.

---

## Chapitre 3 — Technologies

- **Apache Kafka (`3.7.1` en test)** : système de messagerie distribué orienté *log* (topics partitionnés, offsets ordonnés). Sert de point d’entrée unique via le topic `messages`.
- **Apache Spark (`3.5.1`, Scala `2.12.18`)** : moteur de calcul distribué en mémoire traitant des `DataFrame` via un plan d’exécution optimisé (Catalyst).
- **PySpark (`3.5.1`)** : interface Python vers la JVM Spark via `py4j`. Attention : côté Tests, la JVM Spark est unique par processus Python.
- **Spark Structured Streaming** : extension streaming de Spark SQL qui traite un flux infini comme une table qui grandit en micro-batchs.
- **Apache Hudi (`0.15.0`)** : framework Lakehouse (*Hadoop Upserts Deletes and Incrementals*) posé sur Parquet apportant indexation, transactions ACID, Time Travel et nettoyage de versions.
- **Apache Parquet** : format de stockage colonnaire compressé, très efficace pour les requêtes analytiques (ne lit que les colonnes nécessaires).
- **Docker (`Dockerfile` + `docker-compose.storage.yml`)** : isole l’exécution dans un environnement Linux maîtrisé (**Python `3.11.18` + OpenJDK `17.0.21.1`**), contournant l’incompatibilité de Java 21 et Python 3.14.4 présents sur Windows 11.
- **`pytest` (`9.2.0`)** : framework de tests Python utilisant `tmp_path` pour exécuter les 30 tests sans toucher à `data-lake/`.

---

## Chapitre 4 — Fonctionnement réel du code

### 4.1 `configs/storage_config.py` et `configs/spark_config.py`
- `get_storage_config(data_lake_root_override)` : centralise les chemins Bronze, Silver, Gold, checkpoints, DLQ et logs. Si `data_lake_root_override` est fourni (cas des tests `tmp_path`), il prime sur les variables d’environnement pour garantir l’isolation totale.
- `get_bronze_hudi_options`, `get_silver_hudi_options`, `get_gold_hudi_options` : construisent les dictionnaires d’options Hudi (`COPY_ON_WRITE`, `PARQUET`, `DefaultHoodieRecordPayload`, `GLOBAL_SIMPLE` pour Bronze/Silver, `KEEP_LATEST_COMMITS`).
- `create_spark_session(...)` : injecte `JAVA_17_OPENS_OPTIONS` (`--add-opens` / `--add-exports` obligatoires sous Java 17 pour Hudi 0.15.0), `KryoSerializer`, `HoodieSparkKryoRegistrar`, `HoodieSparkSessionExtension`, `HoodieCatalog` et `spark.sql.session.timeZone=UTC`.

### 4.2 [`scripts/hudi_operations.py`](../scripts/hudi_operations.py)
- **Rôle** : boîte à outils réutilisable pour manipuler et maintenir les tables Hudi.
- **Fonctions clés** :
  - `table_exists(base_path)` : vérifie la présence de `.hoodie/hoodie.properties`.
  - `write_hudi_table`, `insert_records`, `upsert_records` : bascule automatiquement en `overwrite` si la table n’existe pas encore, sinon `append` avec `operation=insert` ou `upsert`.
  - `read_hudi_table`, `read_time_travel(as_of_instant)`, `read_incremental(begin_instant, end_instant)`.
  - `list_commits`, `list_cleans`, `count_parquet_files`, `get_table_metadata`.
  - `clean_old_versions(commits_retained)` : enregistre une table externe temporaire en mémoire (`CREATE TABLE IF NOT EXISTS ... USING hudi LOCATION ...`) puis exécute `CALL run_clean(table => ..., retain_commits => ..., clean_policy => 'KEEP_LATEST_COMMITS')`.
- **Erreur rencontrée & résolue** : `CALL run_clean(path => ...)` échoue en Hudi 0.15.0 avec `Argument: table is required` → contourné proprement par l’enregistrement en catalogue mémoire.

### 4.3 [`scripts/kafka_to_bronze.py`](../scripts/kafka_to_bronze.py)
- **Rôle** : ingestion streaming depuis Kafka `messages` vers `bronze_messages` + DLQ Bronze.
- **Entrées** : topic Kafka `messages` (`build_kafka_source_df`).
- **Sorties** : table Hudi `bronze_messages`, fichiers DLQ dans `dlq/bronze/batch_<batch_id>/`, checkpoint `checkpoints/kafka_to_bronze/`, log `logs/kafka_to_bronze.log`.
- **Fonctions clés** :
  - `split_valid_and_invalid_bronze(raw_df)` : parse `raw_payload` avec `from_json(..., BRONZE_MESSAGE_JSON_SCHEMA)` **et** `get_json_object(raw_payload, "$")` + `startswith("{")` (car en mode `PERMISSIVE`, Spark `from_json` renvoie un struct aux champs nuls au lieu de `NULL` sur JSON cassé).
  - `process_bronze_batch(batch_df, batch_id, ...)` : appelée par `foreachBatch`. Écrit la DLQ en `overwrite` par `batch_<batch_id>` et les valides via `upsert_records`. Contient `on_after_hudi_write` pour injecter une panne en test.
  - `run_kafka_to_bronze(...)` : supporte `--available-now` (traitement ponctuel) ou continu (`--processing-time`).

### 4.4 [`scripts/bronze_to_silver.py`](../scripts/bronze_to_silver.py)
- **Rôle** : transformation batch de `bronze_messages` vers `silver_messages` + DLQ Silver.
- **Fonctions clés** :
  - `_empty_to_null`, `_normalize_text` : nettoyage des espaces et chaînes vides.
  - `transform_bronze_to_silver(bronze_df)` : standardise `source`, valide `label ∈ {"spam", "ham"}` (tout le reste → `NULL`), parse `event_time` (`NULL` si invalide) et `ingestion_time` (rejet en DLQ si invalide), déduplique par fenêtre `Window.partitionBy("clean_message_id").orderBy(parsed_ingestion_time DESC)`, calcule `text_length`, `is_labeled`, `ingestion_date`, `silver_processed_at`, et caste selon `SILVER_SCHEMA`.
  - `run_bronze_to_silver(spark, config)` : lève `FileNotFoundError` si Bronze n’existe pas, écrit les rejets dans `dlq/silver/run_<UTC>/` et upserte dans Silver.

### 4.5 [`scripts/silver_to_gold.py`](../scripts/silver_to_gold.py)
- **Rôle** : agrégation analytique de `silver_messages` vers `gold_message_statistics`.
- **Fonctions clés** :
  - `compute_gold_statistics(silver_df)` : transforme `label=NULL` en `label_category="unlabeled"`, regroupe par `(stat_date, source, label_category)`, calcule `message_count`, `avg_text_length` (arrondi à 2 décimales), `missing_event_time_count`, `missing_sender_count`, `missing_subject_count`, ajoute `total_messages_for_source_date` via `Window.partitionBy("stat_date", "source")`, génère `stat_id = concat_ws("|", stat_date, source, label_category)` et `computed_at`.
  - `run_silver_to_gold(spark, config)` : lève `FileNotFoundError` si Silver est absente et exécute `upsert_records` vers Gold.

### 4.6 [`scripts/validate_storage.py`](../scripts/validate_storage.py)
- **Rôle** : audit automatisé des 3 couches, schémas, DLQ et checkpoints.
- **Fonctions clés** :
  - `_check_schema(df, expected_schema, allow_extra_columns)` : vérifie les noms et types Spark hors colonnes `_hoodie_*`.
  - `_count_dlq_records`, `_inspect_checkpoint` : inspecte les DLQ et vérifie que `offsets == commits`.
  - `validate_all_layers(spark, config, require_all_layers=True)` : exécute les contrôles Bronze, Silver, Gold et la comparaison croisée `gold_matches_silver_breakdown` (jointure `full_outer` sur `(stat_date, source, label_category)`), puis renvoie un rapport JSON avec statut `PASS` ou `FAIL`. `main()` retourne le code de sortie `1` en cas de `FAIL`.

---

## Chapitre 5 — Concepts importants à maîtriser

- **DataFrame Spark** : table distribuée typée et immuable (colonnes nommées et schéma `StructType`).
- **Transformation vs Action Spark** : une *transformation* (`filter`, `withColumn`, `groupBy`) est paresseuse (*lazy*) et construit seulement le plan d’exécution ; une *action* (`count()`, `collect()`, `write.save()`) déclenche réellement le calcul distribué.
- **Micro-batch & `foreachBatch`** : Structured Streaming découpe le flux Kafka en petits lots (`micro-batchs`). `foreachBatch` permet d’exécuter du code batch arbitraire (ici, écrire la DLQ puis appeler Hudi `upsert`) sur chaque lot.
- **Checkpoint** : répertoire contenant `offsets/` (ce que Spark a prévu de lire) et `commits/` (ce que Spark a confirmé avoir traité). Permet de reprendre exactement au bon offset après redémarrage.
- **At-Least-Once vs Exactly-Once (POINT CRUCIAL)** :
  - `foreachBatch` garantit **At-Least-Once** (au moins une fois), **et non Exactly-Once de bout en bout**. Si une panne survient *après* l’écriture dans Hudi mais *avant* l’écriture du fichier `commits/` du checkpoint Spark, Spark rejouera le même micro-batch au redémarrage.
  - Nous **compensons** ce rejeu par l’**idempotence** : Hudi `upsert` sur `message_id` met à jour sans dupliquer la ligne, et la DLQ écrite dans `dlq/bronze/batch_<batch_id>/` en mode `overwrite` écrase proprement le répertoire du même lot au lieu d’ajouter des doublons. (Attention : Hudi enregistre tout de même un nouveau commit technique dans `.hoodie/` lors du rejeu.)
- **UPSERT** : *Update + Insert* — insère les nouvelles clés et met à jour les clés déjà présentes en une seule opération atomique.
- **Record Key & Precombine Key** :
  - `recordKey` (`message_id` en Bronze/Silver, `stat_id` en Gold) identifie de façon unique chaque ligne logique.
  - `precombineKey` (`ingestion_time` en Bronze/Silver, `computed_at` en Gold) départage plusieurs versions d’une même `recordKey`. Avec `DefaultHoodieRecordPayload`, la version ayant la `precombineKey` la plus récente gagne **même entre commits différents**.
- **Hudi `COPY_ON_WRITE` (COW) vs `MERGE_ON_READ` (MOR)** :
  - En **COW** (notre choix), chaque écriture réécrit directement des fichiers Parquet complets : lectures très rapides, pas besoin de Compaction, mais coût d’écriture plus élevé lors des mises à jour massives.
  - En **MOR**, les mises à jour s’écrivent dans des fichiers delta logs Avro (`.log.*`) fusionnés plus tard par **Compaction** : écritures rapides, mais lectures plus coûteuses avant compaction.
- **Partitionnement (`partitionPath=source`)** : organise physiquement les fichiers en dossiers `source=sms_spam_collection/` et `source=enron_email_dataset/` (*partition pruning* lors des lectures filtrées par source).
- **Time Travel & Incremental Read** : `as.of.instant` permet de relire la table telle qu’elle était à un commit passé (audit, reproductibilité ML) ; `incremental` permet de ne lire que les changements survenus après un instant T.
- **DLQ (Dead Letter Queue)** : zone de quarantaine évitant qu’un seul message corrompu (*poison pill*) ne fasse planter le pipeline en boucle.
- **Déduplication & `tmp_path`** : dédoublonnage à trois niveaux (intra-batch Spark par `Window`, intra-lot Hudi `combine.before.upsert`, inter-commits Hudi via `GLOBAL_SIMPLE` + `DefaultHoodieRecordPayload`). `tmp_path` est la fixture `pytest` créant un dossier temporaire isolé par test.

---

## Chapitre 6 — Tests et résultats

- **Couverture des 30 tests (`30 passed, 0 failed, 0 skipped` en `326.50s`)** :
  - **Tests unitaires** : validation du parsing JSON et des 6 motifs DLQ (`test_split_valid_and_invalid_bronze_unit`), déduplication par fenêtre (`test_intra_batch_deduplication_by_message_id_and_ingestion_time`), calculs Gold manuels (`test_gold_aggregations_match_manual_calculations`).
  - **Tests d’intégration module** : Kafka réel → Bronze + DLQ (`test_kafka_to_bronze_streaming_valid_and_dlq`), simulation de panne après écriture Hudi et avant commit Spark (`test_kafka_to_bronze_checkpoint_recovery_and_fault_idempotence`), opérations Hudi (`test_hudi_operations.py`), validation multi-couches avec anomalies injectées (`test_validate_storage.py`), et contrats Modules 01/03/04 (`test_module_interfaces.py`).
  - **Distinction importante** : ces 30 tests valident entièrement le module `02-storage-hudi` avec des données synthétiques maîtrisées et un broker Kafka Docker, mais ne constituent pas encore la validation globale de bout en bout avec les modules encore non implémentés des 3 autres étudiantes.
- **Problème JVM rencontré lors du lancement groupé** : au premier essai (`27 passed, 3 failed`), `test_bronze_to_silver.py` démarrait la JVM PySpark sans le JAR Kafka (`include_kafka=False`), provoquant `Failed to find data source: kafka` dans les tests suivants. La création de `tests/conftest.py` (fixture `spark` de portée `session` avec Hudi + Kafka) et le passage du test CLI de `validate_storage.py` en sous-processus ont résolu le problème à 100 %.

---

## Chapitre 7 — Questions possibles du jury (32 Q/R)

1. **Pourquoi Apache Hudi plutôt qu’un simple stockage Parquet ou Hive ?**  
   Parquet seul est immuable : impossible de mettre à jour ou dédupliquer un `message_id` sans réécrire manuellement toute la partition, et sans garantie d’isolation transactionnelle. Hudi ajoute les transactions ACID, l’indexation (`GLOBAL_SIMPLE`), l’`upsert`, le Time Travel et le nettoyage automatique au-dessus de Parquet.
2. **Pourquoi Apache Hudi plutôt que Delta Lake ou Iceberg ?**  
   Hudi a été conçu nativement pour les flux *streaming + upserts* (modèle `recordKey` + `precombineKey` + lecture incrémentale native), ce qui correspond directement à notre ingestion Kafka de messages potentiellement dupliqués ou mis à jour, et c’était le choix imposé par l’architecture du projet.
3. **Pourquoi avoir choisi `COPY_ON_WRITE` (COW) plutôt que `MERGE_ON_READ` (MOR) ?**  
   Nos tables sont fortement lues par l’Étudiante 3 (entraînement MLlib sur Silver) et l’Étudiante 4 (requêtes Superset sur Gold), et nos écritures arrivent regroupées en micro-batchs ou batchs. COW fournit des fichiers Parquet directement consolidés sans surcoût de fusion à la lecture ni gestion d’un job de compaction asynchrone.
4. **Dans quel cas passerais-tu à `MERGE_ON_READ` ?**  
   Si la fréquence d’updates aléatoires devenait très élevée avec une contrainte de latence d’écriture critique (quelques secondes avec beaucoup d’updates épars), car MOR écrit rapidement dans des delta logs Avro avant de compacter plus tard.
5. **Pourquoi la compaction n’est-elle pas exécutée sur tes tables ?**  
   Parce que la compaction Hudi sert à fusionner les delta logs `.log.*` avec les fichiers de base Parquet en mode `MERGE_ON_READ`. En `COPY_ON_WRITE`, il n’y a pas de delta logs ; la maintenance équivalente est le **Cleaning** (`CALL run_clean`), qui supprime les anciennes versions de fichiers Parquet obsolètes.
6. **Pourquoi utiliser Apache Kafka entre les sources et le Data Lake ?**  
   Kafka découple le producteur (Étudiante 1) des consommateurs (Étudiante 2 pour le stockage et Étudiante 3 pour l’inférence temps réel), absorbe les pics de charge et permet la reprise sur panne grâce à la rétention par offsets.
7. **Quelle différence entre un `KafkaConsumer` Python classique et Spark Structured Streaming ?**  
   Un `KafkaConsumer` lit des octets message par message sur un seul processus, sans moteur SQL ni parallélisme distribué natif. Spark Structured Streaming lit Kafka en parallèle, décode le JSON, applique des transformations distribuées, gère les checkpoints et s’intègre directement avec Hudi.
8. **Pourquoi utiliser `foreachBatch` dans `kafka_to_bronze.py` ?**  
   Parce qu’il permet, dans un même micro-batch, de mettre en cache le lot, de séparer les messages invalides vers la DLQ JSON et d’exécuter un `upsert` Hudi sur les valides tout en conservant le suivi d’offsets par Spark.
9. **Garantis-tu `Exactly-Once` de bout en bout ?**  
   Non, et il est important d’être honnête : `foreachBatch` offre une sémantique **At-Least-Once**. En cas de crash entre le commit Hudi et le commit du checkpoint Spark, le micro-batch est rejoué. Grâce à l’`upsert` Hudi sur `message_id` et au mode `overwrite` sur `dlq/bronze/batch_<id>`, le rejeu reste **idempotent** sur les données finales et la DLQ.
10. **Comment as-tu testé réellement la reprise après panne ?**  
    Dans `test_kafka_to_bronze_checkpoint_recovery_and_fault_idempotence`, le callback `on_after_hudi_write` lève une exception juste après le commit Hudi et avant la validation du checkpoint Spark. Au redémarrage, Spark rejoue le batch 1 et le test vérifie qu’il n’y a aucun doublon ni dans `bronze_messages` ni dans `dlq/bronze/batch_1`.
11. **Comment fonctionne l’`UPSERT` dans Hudi ?**  
    Hudi interroge l’index (`GLOBAL_SIMPLE`) pour localiser les fichiers Parquet contenant déjà les `recordKey` entrantes, combine les enregistrements existants et entrants via le payload (`DefaultHoodieRecordPayload`), réécrit de nouvelles versions des fichiers Parquet impactés et enregistre un commit atomique dans `.hoodie/`.
12. **Comment évites-tu les doublons sur toute la chaîne ?**  
    À 3 niveaux : (1) `combine.before.upsert=true` dans Hudi pour le micro-batch Bronze, (2) `GLOBAL_SIMPLE` + `DefaultHoodieRecordPayload` dans Bronze et Silver, et (3) déduplication par `Window` sur `message_id` ordonné par `ingestion_time DESC` dans `bronze_to_silver.py`.
13. **Pourquoi avoir choisi `GLOBAL_SIMPLE` plutôt que l’index `SIMPLE` par défaut ?**  
    Par défaut, `SIMPLE` n’assure l’unicité de `recordKey` qu’*à l’intérieur d’une même partition* (`source + message_id`). Avec `GLOBAL_SIMPLE` et `update.partition.path=true`, même si un `message_id` arrivait avec deux `source` différentes, Hudi déplace la ligne sans créer de doublon (vérifié dans `test_module_interfaces.py`).
14. **Quel problème concret as-tu découvert sur la `precombineKey` ?**  
    Le payload par défaut `OverwriteWithLatestAvroPayload` ne compare `ingestion_time` qu’à l’intérieur d’un même lot, mais laisse une ancienne écriture écraser un commit antérieur. Le passage à `DefaultHoodieRecordPayload` + `hoodie.payload.ordering.field` garantit que la version la plus récente l’emporte aussi entre commits distincts.
15. **Pourquoi trois couches (Bronze, Silver, Gold) au lieu d’une seule table ?**  
    Pour séparer les responsabilités : Bronze garantit l’auditabilité et le rejeu sans perte ; Silver garantit la qualité, les types et le nettoyage pour le ML ; Gold fournit des agrégats rapides et stables pour la BI sans re-scanner tout l’historique.
16. **Comment sont traités les messages invalides ?**  
    Ils ne font jamais planter le pipeline. En Bronze, ils partent vers `dlq/bronze/batch_<id>/` avec un motif précis (`MALFORMED_JSON`, `MISSING_MESSAGE_ID`, etc.). En Silver, les rejets qualité partent vers `dlq/silver/run_<timestamp>/` (`INVALID_INGESTION_TIME`, `EMPTY_TEXT_AFTER_CLEANING`, etc.).
17. **Comment gères-tu le mode `PERMISSIVE` de `from_json` dans Spark ?**  
    En mode `PERMISSIVE`, Spark renvoie une structure dont tous les champs sont `NULL` sur un JSON mal formé au lieu de `parsed IS NULL`. Nous combinons donc `from_json` avec `get_json_object(raw_payload, "$")` et `startswith("{")` pour distinguer `MALFORMED_JSON` d’un objet JSON valide incomplet (`MISSING_MESSAGE_ID`).
18. **Comment gères-tu les labels `null` (ex. e-mails Enron) ?**  
    Règle absolue : ne jamais inventer un label `spam` ou `ham`. En Bronze, `label` reste brut ; en Silver, tout label absent, vide ou inconnu est ramené à `NULL` avec `is_labeled = false` ; en Gold, ils sont comptabilisés dans la catégorie explicite `"unlabeled"`.
19. **Pourquoi Gold ne contient-il pas de prédictions de spam issues d’un modèle ML ?**  
    Parce que l’entraînement et l’inférence ML relèvent du module `03-spark-ml` (Étudiante 3). Gold dans le module 02 produit uniquement des statistiques descriptives et de qualité sur les données Silver.
20. **Comment fonctionne le Time Travel et à quoi sert-il ?**  
    Chaque commit crée un instant horodaté dans `.hoodie/` et conserve les anciens fichiers Parquet tant que le Cleaner ne les a pas supprimés. En lisant avec `.option("as.of.instant", instant)`, on retrouve l’état exact de la table à ce moment (utile pour auditer ou ré-entraîner un modèle sur un snapshot exact).
21. **Comment concilies-tu nettoyage (`KEEP_LATEST_COMMITS`) et Time Travel ?**  
    Nous gardons `hoodie.cleaner.commits.retained = 10` (et `archive_min_commits = 20`) par défaut, ce qui préserve les fichiers Parquet des 10 derniers commits pour le Time Travel. Le nettoyage agressif (`commits_retained=1`) n’est exécuté qu’explicitement via `clean_old_versions`.
22. **Comment fonctionne la lecture incrémentale (`read_incremental`) ?**  
    Avec `hoodie.datasource.query.type=incremental` et `begin.instanttime`, Spark ne lit que les fichiers modifiés après cet instant, ce qui évite de relire toute la table à chaque traitement incrémental.
23. **Quelle est la différence entre traitement batch et streaming dans ton module ?**  
    `kafka_to_bronze.py` est en streaming (`readStream` + `foreachBatch` + checkpoints) pour absorber le flux Kafka. `bronze_to_silver.py` et `silver_to_gold.py` sont des jobs batch idempotents faciles à planifier via Airflow.
24. **Comment la qualité des données est-elle assurée et vérifiée ?**  
    En amont par les contrôles + DLQ dans Bronze et Silver, et en aval par `validate_storage.py`, qui vérifie les schémas, les nullités, l’unicité des clés, la cohérence de `text_length` et `is_labeled`, et la correspondance exacte entre Gold et Silver (`gold_matches_silver_breakdown`).
25. **Pourquoi ne pas comparer directement le nombre de lignes Bronze, Silver et Gold ?**  
    Parce que Bronze peut contenir des messages qui seront rejetés par Silver (ex. `ingestion_time` non parsable) ou dédupliqués, et Gold contient des agrégats (1 ligne par `(date, source, catégorie)`). Il faut donc vérifier que la **somme des `message_count`** de Gold par compartiment correspond aux comptages Silver.
26. **Pourquoi as-tu choisi de partitionner par `source` plutôt que par `ingestion_date` ?**  
    Le projet compte exactement 2 sources bien équilibrées (`sms_spam_collection`, `enron_email_dataset`), ce qui évite le problème de *small files* qu’engendrerait un partitionnement par jour/heure sur de faibles volumes tout en respectant `.env.example` (`HUDI_PARTITION_FIELD=source`).
27. **Comment gères-tu le fuseau horaire des dates ?**  
    `spark_config.py` fixe `spark.sql.session.timeZone=UTC`, garantissant que tous les timestamps ISO 8601 (`...Z`) sont parsés et stockés de manière déterministe en UTC indépendamment du fuseau horaire de la machine hôte.
28. **Pourquoi Docker était-il indispensable sur ton poste Windows ?**  
    Le poste hôte possède Java 21 et Python 3.14.4, alors que PySpark 3.5.1 et Hudi 0.15.0 ne les supportent pas nativement (et Windows nécessite `winutils.exe`). Docker fournit un environnement Linux reproductible avec Python `3.11.18`, OpenJDK `17.0.21.1` (avec `--add-opens`) et les JARs préchargés dans `/opt/ivy2`.
29. **Qu’est-ce que l’erreur `Failed to find data source: kafka` que tu as corrigée en Phase 5 ?**  
    PySpark réutilise une seule JVM par processus Python. Comme le premier fichier de test lançait Spark sans le package Kafka, les tests Kafka suivants ne pouvaient plus charger le JAR Kafka. Une fixture `spark` partagée dans `tests/conftest.py` avec Hudi + Kafka chargés dès le départ a résolu le problème.
30. **Comment `03-spark-ml` (Étudiante 3) consomme-t-il tes données ?**  
    En lisant `silver_messages` via `spark.read.format("hudi").load(...)` et en filtrant `WHERE is_labeled = true` (ou `label IS NOT NULL`) pour n’entraîner le classifieur que sur des données réellement étiquetées.
31. **Comment `04-orchestration-dashboard` (Étudiante 4) s’intègre-t-il avec ton module ?**  
    Airflow peut exécuter périodiquement `bronze_to_silver.py`, `silver_to_gold.py`, `hudi_operations.py --action clean` et `validate_storage.py` (code retour `0` ou `1`), tandis que Superset exploite les agrégats de `gold_message_statistics`.
32. **Quelles sont les limites actuelles de ton module ?**  
    Les tests tournent en Spark `local[*]` dans Docker (non encore déployés sur cluster multi-nœuds), et l’intégration réelle avec le code des trois autres étudiantes reste à valider ensemble lors de la fusion dans `develop` et de la finalisation du `docker-compose.yml` racine.

---

## Chapitre 8 — Présentation orale

### 8.1 Présentation courte (3 minutes)
> « Bonjour, dans le projet `IL-15-SPAM-DETECTION`, je suis responsable du module `02-storage-hudi`, c’est-à-dire du Data Lake et du Lakehouse sous Apache Hudi.  
> L’objectif est de recevoir en continu les SMS et e-mails publiés par le module d’ingestion sur le topic Kafka `messages`, de les stocker de manière fiable, nettoyée et exploitable pour l’entraînement Machine Learning et les tableaux de bord.  
> Pour cela, j’ai conçu une **architecture Medallion à trois couches** entièrement gérée avec **Apache Hudi `0.15.0` en format Parquet (`COPY_ON_WRITE`)** sur **Spark `3.5.1`** :  
> - **Bronze (`bronze_messages`)** : ingérée en Spark Structured Streaming via `foreachBatch` avec reprise sur checkpoint et isolation des messages invalides dans une **Dead Letter Queue**.  
> - **Silver (`silver_messages`)** : nettoyée, normalisée, typée et dédupliquée par `message_id` et `ingestion_time`, en respectant strictement la règle métier de ne jamais inventer de label sur les e-mails Enron non étiquetés.  
> - **Gold (`gold_message_statistics`)** : agrégée par jour, source et catégorie (`spam`, `ham`, `unlabeled`) avec des indicateurs de qualité de données.  
> L’ensemble s’exécute dans Docker avec Python 3.11 et Java 17, dispose d’un script de validation inter-couches `validate_storage.py` et est validé par **30 tests `pytest` automatisés et réussis** dans des répertoires isolés. »

### 8.2 Présentation technique détaillée (5 minutes)
> « Sur le plan technique, mon module s’articule autour de cinq scripts modulaires et deux fichiers de configuration.  
> Côté configuration, `spark_config.py` initialise Spark `3.5.1` avec `KryoSerializer`, le catalogue Hudi (`HoodieCatalog`), les bundles Hudi `0.15.0` et Kafka `3.5.1`, ainsi que les options JVM `--add-opens` indispensables pour exécuter Hudi sur OpenJDK 17. `storage_config.py` définit les schémas `StructType` stricts et les options Hudi : clé d’unicité `message_id`, `precombineKey=ingestion_time`, partitionnement Hive par `source`, index global `GLOBAL_SIMPLE` pour empêcher les doublons même entre partitions différentes, et payload `DefaultHoodieRecordPayload` afin qu’une écriture plus ancienne ne puisse jamais écraser un commit plus récent.  
> Le cœur Hudi est regroupé dans `hudi_operations.py`, qui implémente `INSERT`, `UPSERT`, le **Time Travel** (`as.of.instant`), la lecture incrémentale et le nettoyage de fichiers obsolètes via `CALL run_clean`.  
> L’ingestion `kafka_to_bronze.py` lit Kafka en streaming et utilise `foreachBatch`. Les messages invalides sont isolés dans `dlq/bronze/batch_<id>/` en mode `overwrite`. Vis-à-vis de la tolérance aux pannes, `foreachBatch` fournit une garantie *At-Least-Once* : j’ai testé par injection de panne qu’en cas de crash entre le commit Hudi et le commit du checkpoint Spark, le rejeu au redémarrage reste idempotent sans créer de doublon dans Bronze ni en DLQ.  
> Ensuite, `bronze_to_silver.py` normalise les textes, transforme les chaînes vides en `NULL`, rejette les enregistrements corrompus vers `dlq/silver/` et déduplique par fenêtre Spark. `silver_to_gold.py` produit les agrégats quotidiens avec une clé déterministe `stat_id`. Enfin, `validate_storage.py` audite les schémas, les clés, la cohérence de `text_length` et `is_labeled`, et vérifie que chaque compartiment Gold correspond exactement aux données Silver.  
> Les 30 tests `pytest` — unitaires, intégration Kafka réelle, panne/reprise et contrats d’interface avec les modules 01, 03 et 04 — passent tous dans Docker (`30 passed in 326.50s`). »

### 8.3 Schéma à tracer au tableau
```text
[Kafka: topic "messages"]
          │
          ▼  (Spark Structured Streaming + Checkpoint offsets/commits)
  kafka_to_bronze.py ──► Invalides ──► DLQ Bronze (batch_<id>)
          │
          ▼  (UPSERT Hudi COW, GLOBAL_SIMPLE, DefaultHoodieRecordPayload)
  [BRONZE] bronze_messages (Parquet, partition: source)
          │
          ▼  (Trim, typage, dédup Window, label=null préservé)
  bronze_to_silver.py ──► Rejets ──► DLQ Silver
          │
          ▼  (UPSERT Hudi COW)
  [SILVER] silver_messages ──────► Module 03 (MLlib WHERE is_labeled=true)
          │
          ▼  (Agrégats quotidiens descriptifs & qualité)
  silver_to_gold.py
          │
          ▼  (UPSERT Hudi COW, stat_id déterministe)
  [GOLD] gold_message_statistics ► Module 04 (Airflow / Superset)
```

### 8.4 Points forts et limites à reconnaître honnêtement
- **Points forts** :
  - Architecture Medallion complète (Bronze, Silver, Gold), modulaire et testable en CLI.
  - Découverte et résolution réelle de bugs Hudi/Spark avancés (`DefaultHoodieRecordPayload`, `CALL run_clean`, `from_json` en mode `PERMISSIVE`, JVM unique Spark en tests).
  - Double DLQ (Bronze + Silver), reprise streaming testée par injection de panne, et `validate_storage.py` faisant office de garde-fou qualité.
  - Environnement Docker reproductible résolvant les incompatibilités Windows/Java 21/Python 3.14.4.
- **Limites honnêtes** :
  - Streaming *At-Least-Once* avec écritures idempotentes (et non *Exactly-Once* transactionnel distribué de bout en bout).
  - Exécution testée en Spark `local[*]` et avec un broker Kafka dédié au module (l’intégration complète avec le code réel des autres étudiantes et le `docker-compose.yml` racine reste à effectuer en équipe).
