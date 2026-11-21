# Architecture Système Globale - IL-15-SPAM-DETECTION

Ce document détaille l'architecture globale de la plateforme Big Data, les technologies utilisées, les flux de données et l'interaction entre les quatre modules.

---

## 1. Vue d'Ensemble des Flux de Données

```text
  +-------------------------------------------------------------------------+
  |                             SOURCES DE DONNÉES                          |
  |   [SMS Spam Collection]                 [Enron Email Dataset]           |
  |     (Labels: spam / ham)                 (Labels: null par défaut)      |
  +------------------------------------+------------------------------------+
                                       |
                                       v
               +-----------------------------------------------+
               |          01-INGESTION-KAFKA (Étudiant 1)       |
               |  - Producteurs Python (Pydantic / KafkaProducer)|
               |  - Validation stricte du schéma JSON           |
               +-----------------------+-----------------------+
                                       |
                                       v
               +-----------------------------------------------+
               |              TOPIC APACHE KAFKA               |
               |                  "messages"                   |
               +-------------------+---------------+-----------+
                                   |               |
             +---------------------+               +----------------------+
             | (Flux d'ingestion Lake)             | (Flux streaming live)|
             v                                     v
+-------------------------------+      +----------------------------------+
|   02-STORAGE-HUDI (Étudiant 2) |      |     03-SPARK-ML (Étudiant 3)     |
| - Consommation du topic       |      | - Spark Structured Streaming     |
| - Écriture ACID Apache Hudi   |      | - Tokenizer / TF-IDF             |
| - Table Bronze 'bronze_messages' |   | - Inférence du modèle entraîné   |
| - Support Upserts & Time Travel|     | - Classification Spam vs Ham     |
+---------------+---------------+      +-----------------+----------------+
                |                                        |
                | (Données persistées)                   | (Scoring live)
                v                                        v
+-------------------------------------------------------------------------+
|                  04-ORCHESTRATION & DASHBOARD (Étudiant 4)              |
|                                                                         |
|   [APACHE AIRFLOW]                                [APACHE SUPERSET]     |
|   - DAG de réentraînement Spark MLlib             - Tableaux de bord    |
|   - DAG de compactage & maintenance Hudi          - Monitoring spam/ham |
|   - Contrôles de qualité des données              - KPIs temps réel     |
+-------------------------------------------------------------------------+
```

---

## 2. Description Détaillée des Composants

### A. Module 01 : Ingestion & Streaming (Étudiant 1)
- **Objectif** : Transformer les sources statiques (SMS Spam Collection et Enron) en flux de streaming réalistes.
- **Rôle technique** :
  - Extraction et parsing des formats bruts (fichiers texte, TSV, maildir Enron).
  - Normalisation selon le schéma JSON partagé.
  - Publication séquentielle ou horodatée dans le topic Kafka **`messages`**.
  - Gestion des erreurs et validation de la structure des messages.

### B. Module 02 : Data Lake Bronze & Stockage ACID (Étudiant 2)
- **Objectif** : Garantir la persistance et la traçabilité de tous les messages entrants sans perte de données.
- **Rôle technique** :
  - Consommation continue du topic Kafka `messages`.
  - Écriture dans une table Apache Hudi (`bronze_messages`) en format Parquet.
  - Définition des clés :
    - `recordKey` : `message_id`
    - `precombineKey` : `ingestion_time`
    - `partitionPath` : `source` (ou date `year/month/day`).
  - Prise en charge des garanties transactionnelles ACID et du Time-Travel (historique des commits).

### C. Module 03 : Traitement Distribué, Entraînement & Streaming (Étudiant 3)
- **Objectif** : Développer l'intelligence analytique pour détecter les spams.
- **Rôle technique** :
  - **Batch Training (Spark MLlib)** : Entraînement d'un pipeline de NLP (Nettoyage, RegexTokenizer, StopWordsRemover, HashingTF / CountVectorizer, IDF, Classifieur comme LogisticRegression ou NaiveBayes) sur les données étiquetées (`label IS NOT NULL`).
  - **Streaming Inference (Spark Structured Streaming)** : Consommation en direct depuis Kafka, application du modèle sérialisé, et génération de prédictions avec score de confiance.

### D. Module 04 : Orchestration & Restitution Visuelle (Étudiant 4)
- **Objectif** : Automatiser les processus récurrents et restituer la valeur métier sous forme de graphiques.
- **Rôle technique** :
  - **Apache Airflow** :
    - Automatisation du réentraînement du modèle Spark sur les nouvelles données accumulées dans Hudi.
    - Déclenchement des tâches de maintenance (compaction Hudi, nettoyage des checkpoints).
  - **Apache Superset** :
    - Tableaux de bord de monitoring (taux de spam par source, volumétrie temporelle, expéditeurs suspects, temps de réponse).
    - Métriques d'évaluation des modèles (Précision, Rappel, F1-Score).

---

## 3. Infrastructure Commune (Docker Compose)
L'ensemble de ces services sera instancié au travers d'un fichier `docker-compose.yml` unifié sur un réseau de pont dédié (`spam-detection-network`), assurant l'isolation et la reproductibilité des environnements.
