# Rapport de Tests & Validation — Module `02-storage-hudi`

**Projet** : `IL-15-SPAM-DETECTION`  
**Module** : `02-storage-hudi` (Data Lake & Lakehouse Apache Hudi — Étudiante 2)  
**Branche Git** : `feature/storage`  
**Date de consolidation** : 2026-12-03

---

## 1. Environnement et versions réellement utilisés

Tous les tests ont été exécutés dans l’environnement Docker isolé du module (`02-storage-hudi/docker-compose.storage.yml`) :

| Composant | Version vérifiée | Rôle |
|---|---|---|
| **OS conteneur** | Debian 12 (`python:3.11-slim-bookworm`) | Isolation vis-à-vis de Windows 11 / Java 21 / Python 3.14 |
| **Python** | `3.11.18` | Runtime PySpark et `pytest` |
| **Java (JVM)** | OpenJDK `17.0.21.1` (`--add-opens` activés) | Runtime Spark/Hadoop/Hudi |
| **Apache Spark / PySpark** | `3.5.1` (Scala `2.12.18`) | Moteur batch et Structured Streaming |
| **Apache Hudi** | `0.15.0` (`hudi-spark3.5-bundle_2.12:0.15.0`) | Stockage Lakehouse Parquet `COPY_ON_WRITE` |
| **Connecteur Spark–Kafka** | `spark-sql-kafka-0-10_2.12:3.5.1` | Source streaming Kafka |
| **Broker Kafka (tests)** | `apache/kafka:3.7.1` (mode KRaft) | Broker local pour les tests streaming |
| **Framework de test** | `pytest 9.2.0` | Exécution automatisée avec isolation `tmp_path` |

---

## 2. Commandes exécutées

```powershell
# 1. Démarrage du broker Kafka de test
docker compose -f 02-storage-hudi/docker-compose.storage.yml up -d --wait kafka

# 2. Exécution de la suite complète (30 tests) dans le conteneur hudi-spark
docker compose -f 02-storage-hudi/docker-compose.storage.yml run --rm hudi-spark pytest -v -o cache_dir=/tmp/pytest_cache tests/
```

---

## 3. Résultats réels obtenus (suite complète)

- **Lancement final unifié** (`Command exited with code 0`) :
  - **Total collecté** : `30` tests
  - **Réussis (`PASSED`)** : **`30`**
  - **Échoués (`FAILED`)** : `0`
  - **Ignorés (`SKIPPED`)** : `0`
  - **Durée réelle** : `326.50s` (`0:05:26`)

### Inventaire complet des 30 tests exécutés

| Fichier | Test | Couverture | Statut |
|---|---|---|---|
| `tests/test_hudi_operations.py` | `test_insert_creates_table_and_partitions` | Init table Hudi COW Parquet + partitions `source` | `PASSED` |
| `tests/test_hudi_operations.py` | `test_upsert_and_precombine_recent_then_older` | UPSERT, `DefaultHoodieRecordPayload`, `precombineKey=ingestion_time` | `PASSED` |
| `tests/test_hudi_operations.py` | `test_time_travel_reads_previous_commit` | Time Travel `as.of.instant` | `PASSED` |
| `tests/test_hudi_operations.py` | `test_incremental_read_returns_only_changes_after_instant` | Lecture incrémentale entre commits | `PASSED` |
| `tests/test_hudi_operations.py` | `test_metadata_inspection` | Inspection `.hoodie/hoodie.properties`, commits, Parquet | `PASSED` |
| `tests/test_hudi_operations.py` | `test_clean_old_versions_removes_superseded_parquet_files` | `CALL run_clean` (`KEEP_LATEST_COMMITS`) | `PASSED` |
| `tests/test_kafka_to_bronze.py` | `test_split_valid_and_invalid_bronze_unit` | Validation schéma + 6 motifs de rejet DLQ | `PASSED` |
| `tests/test_kafka_to_bronze.py` | `test_kafka_to_bronze_streaming_valid_and_dlq` | Streaming Kafka réel → Bronze + métadonnées + DLQ | `PASSED` |
| `tests/test_kafka_to_bronze.py` | `test_kafka_to_bronze_checkpoint_recovery_and_fault_idempotence` | Injection de panne après Hudi / avant commit Spark + reprise sans doublon | `PASSED` |
| `tests/test_bronze_to_silver.py` | `test_missing_bronze_raises_file_not_found` | Erreur contrôlée si Bronze absente | `PASSED` |
| `tests/test_bronze_to_silver.py` | `test_optional_fields_cleaning_and_whitespace_normalization` | Trim, `""` → `NULL`, normalisation espaces & `source` | `PASSED` |
| `tests/test_bronze_to_silver.py` | `test_valid_and_invalid_dates_handling` | ISO 8601, `event_time` invalide → `NULL`, `ingestion_time` invalide → DLQ | `PASSED` |
| `tests/test_bronze_to_silver.py` | `test_intra_batch_deduplication_by_message_id_and_ingestion_time` | Déduplication par `Window` sur `message_id` | `PASSED` |
| `tests/test_bronze_to_silver.py` | `test_null_and_unknown_labels_never_invented` | Conservation stricte des labels `NULL`/inconnus | `PASSED` |
| `tests/test_bronze_to_silver.py` | `test_invalid_records_routed_to_silver_dlq` | Routage DLQ Silver et motifs exacts | `PASSED` |
| `tests/test_bronze_to_silver.py` | `test_silver_upsert_updates_and_idempotent_replay` | UPSERT Silver et rejeu idempotent | `PASSED` |
| `tests/test_bronze_to_silver.py` | `test_silver_schema_types_and_isolation` | Conformité exacte à `SILVER_SCHEMA` et isolation `tmp_path` | `PASSED` |
| `tests/test_silver_to_gold.py` | `test_missing_silver_raises_file_not_found` | Erreur contrôlée si Silver absente | `PASSED` |
| `tests/test_silver_to_gold.py` | `test_gold_aggregations_match_manual_calculations` | Agrégats quotidiens par `source`/`label_category` (`unlabeled` inclus) vérifiés à la main | `PASSED` |
| `tests/test_silver_to_gold.py` | `test_deterministic_stat_id_and_idempotent_upsert_replay` | Déterminisme de `stat_id`, UPSERT Gold et rejeu | `PASSED` |
| `tests/test_silver_to_gold.py` | `test_gold_schema_metadata_and_isolation` | Conformité exacte à `GOLD_SCHEMA` et métadonnées Hudi | `PASSED` |
| `tests/test_validate_storage.py` | `test_missing_tables_fail_when_required` | Détection `FAIL` si tables absentes | `PASSED` |
| `tests/test_validate_storage.py` | `test_valid_medallion_pipeline_passes_with_different_layer_counts` | Validation `PASS` avec écarts légitimes Bronze/Silver/Gold | `PASSED` |
| `tests/test_validate_storage.py` | `test_detects_duplicate_message_ids_in_bronze` | Détection de doublons injectés via Hudi `insert` | `PASSED` |
| `tests/test_validate_storage.py` | `test_detects_null_or_empty_identifiers` | Détection d’identifiants vides/null | `PASSED` |
| `tests/test_validate_storage.py` | `test_detects_invalid_silver_values_and_inconsistencies` | Détection `source`/`label`/`text` invalides et incohérences `text_length`/`is_labeled` | `PASSED` |
| `tests/test_validate_storage.py` | `test_detects_incorrect_gold_aggregates` | Détection d’écart entre Gold et le recomptage Silver | `PASSED` |
| `tests/test_validate_storage.py` | `test_cli_nonzero_exit_code_and_isolation` | Vérification du code de sortie CLI `1` en échec via sous-processus | `PASSED` |
| `tests/test_module_interfaces.py` | `test_global_simple_index_enforces_cross_partition_uniqueness` | Unicité globale de `message_id` entre partitions (`GLOBAL_SIMPLE`) | `PASSED` |
| `tests/test_module_interfaces.py` | `test_end_to_end_interfaces_with_modules_01_03_04` | Contrat JSON Schema (Module 01), filtrage ML `is_labeled` (Module 03), KPIs Gold (Module 04) | `PASSED` |

---

## 4. Anomalies rencontrées et corrections appliquées

1. **Écrasement de mises à jour plus anciennes entre commits Hudi** :
   - *Anomalie* : avec le payload par défaut `OverwriteWithLatestAvroPayload`, un `upsert` ayant un `ingestion_time` plus ancien écrasait un commit plus récent.
   - *Correction* : activation de `DefaultHoodieRecordPayload` et `hoodie.payload.ordering.field` dans `configs/storage_config.py`.
2. **Appel SQL `CALL run_clean` en Hudi 0.15.0** :
   - *Anomalie* : `CALL run_clean(path => ...)` levait `assertion failed: Argument: table is required`.
   - *Correction* : création d’une référence de table externe en mémoire (`CREATE TABLE IF NOT EXISTS ... USING hudi LOCATION ...`) puis `CALL run_clean(table => ...)` dans `scripts/hudi_operations.py`.
3. **Détection des JSON invalides en mode `PERMISSIVE` Spark** :
   - *Anomalie* : `from_json("{bad-json", schema)` retournait un `Struct` non null à champs nuls au lieu de `NULL`.
   - *Correction* : combinaison de `from_json`, `get_json_object(raw_payload, "$")` et `startswith("{")` dans `scripts/kafka_to_bronze.py`.
4. **Conflit de JVM unique lors de l’exécution groupée de `pytest tests/`** :
   - *Anomalie* : lors du 1er lancement global (`27 passed, 3 failed`), `test_bronze_to_silver.py` démarrait la JVM PySpark avec `include_kafka=False`, empêchant les tests Kafka suivants de charger `spark-sql-kafka-0-10` (`Failed to find data source: kafka`).
   - *Correction* : création de `tests/conftest.py` fournissant une fixture `spark` de portée `session` chargée avec **les deux bundles Hudi + Kafka**, et exécution du test CLI de `validate_storage.py` en sous-processus isolé pour ne pas arrêter la session partagée.

---

## 5. Limites connues et périmètre d’intégration

- **Intégration multi-modules** : les contrats d’interface avec les modules 01 (`docs/schemas/message_schema.json`), 03 (lecture de `silver_messages` filtrée sur `is_labeled = true`) et 04 (lecture de `gold_message_statistics` et code retour CLI de `validate_storage`) sont vérifiés côté `02-storage-hudi`, mais **l’intégration globale de bout en bout avec le code réel des autres étudiantes n’a pas encore été exécutée** car leurs modules (`01-ingestion-kafka`, `03-spark-ml`, `04-orchestration-dashboard`) et le `docker-compose.yml` racine sont encore à l’état de squelette.
- **Sémantique streaming** : Spark Structured Streaming avec `foreachBatch` garantit *At-Least-Once* ; l’idempotence sur rejeu a été prouvée par test d’injection de panne pour `bronze_messages` (via Hudi UPSERT) et `dlq/bronze/batch_<id>` (via `overwrite`), sans prétendre à une sémantique *Exactly-Once* globale non prouvée.
- **Mode d’exécution** : les tests utilisent Spark en mode `local[*]` dans Docker (non testé sur cluster multi-workers).

---

## 6. Conclusion

Le module **`02-storage-hudi`** est **validé techniquement et fonctionnellement** sur son périmètre complet (Bronze, Silver, Gold, DLQ, Checkpoints, Hudi `COPY_ON_WRITE`, Time Travel, lecture incrémentale, nettoyage, validation et contrats d’interface), avec **30/30 tests réussis** dans Docker et une isolation complète préservant `02-storage-hudi/data-lake/` et les autres modules.
