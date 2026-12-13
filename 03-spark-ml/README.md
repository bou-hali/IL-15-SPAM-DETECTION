# Module 03 : Traitement Distribué, Spark MLlib & Inférence Hudi (`03-spark-ml`)

**Responsable : Étudiant 3**  
**Branche Git : `feature/module-03-spark-ml`** (cible d’intégration `feature/spark-ml` → `develop`)

---

## 1. Architecture & Intégration Data Lake

Le module `03-spark-ml` constitue le moteur Machine Learning du projet **IL-15-SPAM-DETECTION** :

- **Entrée Batch (Module 02 → Module 03)** : table Apache Hudi **`silver_messages`** (`COPY_ON_WRITE`, format Parquet, partitionnée par `source`), située par défaut à `/opt/data-lake/silver/messages` (`HUDI_SILVER_BASE_PATH`).
  - Règle stricte : seuls les enregistrements étiquetés (`is_labeled = true` et `label IN ('spam', 'ham')`) sont utilisés pour l’apprentissage supervisé. Les e-mails Enron non étiquetés (`label IS NULL`) et toute autre valeur sont exclus.
- **Sortie Analytique Gold (Module 03 → Module 04)** : table Apache Hudi **`gold_ml_predictions`** (`COPY_ON_WRITE`, format Parquet, `recordKey = message_id`, `partitionPath = source`, `precombineKey = ingestion_time`), située à `/opt/data-lake/gold/ml_predictions` (`HUDI_GOLD_PREDICTIONS_BASE_PATH`).
  - Coexiste sans conflit avec `gold/message_statistics` (propriété du Module 02).
  - Conserve strictement les noms et types des colonnes `source` (`StringType`, non nullable) et `label` (`StringType`, nullable) alignés sur `SILVER_SCHEMA`.

---

## 2. Stack Technique & Dépendances

| Composant | Version verrouillée | Rôle |
|---|---|---|
| **Image Docker** | `python:3.11-slim-bookworm` | Environnement Linux isolé |
| **Python** | `3.11` | Runtime PySpark et `pytest` |
| **Java (JVM)** | OpenJDK `17` (`--add-opens`) | Requis par Spark 3.5.1 et Hudi 0.15.0 |
| **Apache Spark / PySpark** | `3.5.1` (Scala `2.12`) | Traitement distribué et MLlib |
| **Apache Hudi** | `0.15.0` (`hudi-spark3.5-bundle_2.12:0.15.0`) | Lecture Silver et écriture Gold ACID |
| **Python libs** | `pyspark==3.5.1`, `numpy>=1.24.0,<2.0.0`, `scikit-learn>=1.3.0`, `python-dotenv>=1.0.0`, `jsonschema>=4.21.0`, `pytest>=7.4.0` | Voir [requirements.txt](requirements.txt) |

> **Note Dockerfile** : `/opt/ivy2` pré-cache uniquement `org.apache.hudi:hudi-spark3.5-bundle_2.12:0.15.0` pour le moment. Le connecteur Kafka (`spark-sql-kafka-0-10_2.12:3.5.1`) sera ajouté en Phase 4.

---

## 3. Structure du Module & Rôle des Scripts

```text
03-spark-ml/
├── Dockerfile                      # Python 3.11 + OpenJDK 17 + Spark 3.5.1 + pré-cache Ivy2 Hudi 0.15.0
├── docker-compose.ml.yml           # Conteneur autonome spark-ml monté sur /opt/data-lake
├── README.md                       # Documentation du module
├── requirements.txt                # Dépendances Python verrouillées
├── configs/
│   ├── __init__.py
│   ├── spark_config.py             # Factory SparkSession (Hudi 0.15.0, Kryo, HoodieCatalog, UTC, Java 17)
│   └── ml_config.py                # Chemins Medallion, EXPECTED_SILVER_SCHEMA, GOLD_PREDICTIONS_SCHEMA, options Hudi
├── batch_training/
│   ├── __init__.py
│   ├── data_loader.py              # Lecture Hudi (snapshot/incrémental), inspection schéma, filtrage spam/ham
│   ├── explore_silver.py           # Phase 1 : audit schéma, distributions, valeurs manquantes et anomalies
│   ├── feature_pipeline.py         # Normalisation texte, Tokenizer/RegexTokenizer, StopWordsRemover, TF-IDF, NaiveBayes & LogisticRegression
│   └── train_evaluate.py           # Déduplication texte, split stratifié Train/Test, métriques, save/load modèle
├── streaming_inference/
│   ├── __init__.py
│   └── predictor.py                # Validation contrat Module 02, scoring PipelineModel, écriture gold/ml_predictions
├── models/                         # Modèles sérialisés & metrics.json (exclus de Git via .gitignore)
└── tests/                          # Tests unitaires et contrats Hudi (sans données d'entraînement fictives)
```

---

## 4. Stratégie de Déduplication Anti-Fuite (Train / Test)

Avant la séparation stratifiée `split_train_test`, `train_evaluate.py` applique par défaut `deduplicate_by_text` sur la colonne normalisée `prepared_text` (désactivable via `--no-deduplicate-text` ou `deduplicate_text=False`) :

1. **Détection des conflits d’étiquettes** : si un même texte normalisé apparaît avec plusieurs labels distincts (`spam` et `ham`), ces groupes ambigus sont exclus par défaut (`drop_conflicting_labels=True`).
2. **Déduplication déterministe** : pour chaque texte normalisé unique, une seule ligne représentative est conservée via une fenêtre ordonnée par `(ingestion_time DESC, message_id ASC)`.
3. **Garantie** : aucun message textuellement identique ne peut figurer simultanément dans les ensembles `Train` et `Test`.

**Limites connues de cette stratégie :**
- Ne détecte que les **doublons exacts après normalisation** (minuscules, espaces réduits) ; les quasi-doublons (ex. numéro ou URL légèrement modifiés) restent distincts.
- Modifie la distribution apparente des classes si une classe (souvent `spam`) comporte davantage de répétitions exactes.
- Si `drop_conflicting_labels=False`, la conservation de l’étiquette la plus récente suppose que le dernier commit fait foi.

---

## 5. État d’Avancement des Phases

| Phase | Statut | Périmètre |
|---|---|---|
| **Phase 1 — Lecture & Exploration Silver** | **Réalisée** (prête pour exécution sur données réelles) | Lecture Hudi `silver_messages`, vérification `SILVER_SCHEMA`, filtrage `is_labeled=true`, distribution classes, valeurs manquantes, anomalies. |
| **Phase 2 — Préparation MLlib & Contrats** | **Réalisée** (aucun entraînement lancé sans données réelles) | Pipelines NLP (`Tokenizer`/`RegexTokenizer`, `StopWordsRemover`, `CountVectorizer`/`HashingTF` + `IDF`), `NaiveBayes`, `LogisticRegression`, déduplication anti-fuite, split stratifié, métriques (`Accuracy`, `Precision`, `Recall`, `F1`, matrice de confusion, `ROC-AUC`), sauvegarde/chargement, `predictor.py` vers `gold/ml_predictions`, tests unitaires. |
| **Phase 3 — Entraînement & Évaluation réels** | **En attente** (bloqué tant que `/opt/data-lake/silver/messages` n’est pas alimenté) | Exécution sur les données réelles issues des Modules 01 et 02, comparaison Naive Bayes vs Logistic Regression, sélection et sauvegarde du meilleur modèle. |
| **Phase 4 — Streaming Kafka → Hudi Gold** | **En attente** (après validation Phase 3) | Consommation temps réel du topic Kafka `messages` via Spark Structured Streaming et écriture continue dans `gold/ml_predictions`. |

---

## 6. Commandes d’Exécution (Docker)

### 1. Construire l’image Docker `spark-ml`
```powershell
docker compose -f 03-spark-ml/docker-compose.ml.yml build spark-ml
```

### 2. Exécuter les tests unitaires et contrats Hudi (sans données d’entraînement fictives)
```powershell
docker compose -f 03-spark-ml/docker-compose.ml.yml run --rm spark-ml pytest -v -o cache_dir=/tmp/pytest_cache tests/
```

### 3. Explorer la couche Silver réelle (dès alimentation par les Modules 01 et 02)
```powershell
docker compose -f 03-spark-ml/docker-compose.ml.yml run --rm spark-ml python3 -m batch_training.explore_silver
```

### 4. Entraîner et évaluer les modèles sur la couche Silver réelle (Phase 3)
```powershell
docker compose -f 03-spark-ml/docker-compose.ml.yml run --rm spark-ml python3 -m batch_training.train_evaluate
```
*(Option : ajouter `--no-deduplicate-text` pour désactiver la déduplication textuelle avant split.)*
