# IL-15-SPAM-DETECTION : Architecture Big Data pour la Détection de Spam en Streaming et Batch

Projet de fin de module Big Data - Master 2.  
Plateforme distribuée complète combinant streaming, stockage moderne en Lakehouse (ACID), classification Machine Learning en temps réel et orchestration de dashboards analytiques.

---

## 1. Vue d'Ensemble du Projet

Le projet **IL-15-SPAM-DETECTION** a pour objectif de concevoir, implémenter et déployer un pipeline de traitement Big Data capable de :
1. **Ingérer en continu** des flux hétérogènes de messages (SMS et e-mails professionnels).
2. **Persister de manière fiable et ACID** les données brutes au sein d'un Data Lake (couche Bronze avec Apache Hudi).
3. **Classifier en temps réel** (Spam vs Ham) les messages via des pipelines Spark MLlib et Spark Structured Streaming.
4. **Orchestrer les cycles de vie des données et des modèles** avec Apache Airflow et restituer les indicateurs clés (KPIs) via des tableaux de bord interactifs Apache Superset.

---

## 2. Sources de Données Utilisées

Le projet s'appuie exclusivement sur deux sources de référence :

1. **SMS Spam Collection** :
   - SMS labellisés explicitement à la source (`spam` ou `ham`).
   - Format court, dépourvu d'objet (`subject` = `null`), axé sur le texte brut.
2. **Enron Email Dataset** :
   - E-mails d'entreprise réels comprenant des métadonnées riches (`sender`, `recipient`, `subject`, `text`, `event_time`).
   - **Important** : Les e-mails Enron ne sont pas automatiquement considérés comme étiquetés `spam` ou `ham` (champ `label` positionné à `null` par défaut, ou annotés séparément si un sous-ensemble supervisé est injecté).

---

## 3. Contrat d'Échange Partagé

Tous les composants de la chaîne communiquent au travers d'un **topic Apache Kafka unique et obligatoire** :
* **Topic Kafka** : `messages`
* **Format des messages** : JSON standardisé respectant le schéma partagé.

### Résumé des champs du schéma :
- `message_id` (string, UUID obligatoire)
- `source` (string, `sms_spam_collection` ou `enron_email_dataset`)
- `sender` (string | null)
- `recipient` (string | null)
- `subject` (string | null)
- `text` (string, contenu textuel)
- `label` ("spam" | "ham" | null)
- `event_time` (string ISO 8601 | null)
- `ingestion_time` (string ISO 8601, obligatoire)

> Pour consulter la spécification formelle, référez-vous à [`docs/schemas/message_schema.md`](docs/schemas/message_schema.md).

---

## 4. Organisation de l'Équipe et Modules

Le projet est structuré en 4 modules isolés et une couche d'intégration partagée :

| Module | Responsable | Technologies | Objectifs |
|---|---|---|---|
| **`01-ingestion-kafka`** | Étudiant 1 | Python, Apache Kafka, Pydantic | Ingestion des sources, producteurs vers le topic `messages`, validation du format JSON. |
| **`02-storage-hudi`** | Étudiant 2 | Apache Hudi, Data Lake Bronze, Parquet | Consommation du topic `messages`, persistance ACID, gestion des commits, partitionnement temporel. |
| **`03-spark-ml`** | Étudiant 3 | Spark SQL, Spark MLlib, Structured Streaming | Entraînement batch des modèles de classification, inférence temps réel au fil de l'eau. |
| **`04-orchestration-dashboard`** | Étudiant 4 | Apache Airflow, Apache Superset | DAGs d'orchestration (réentraînement, contrôles qualité), dashboards de supervision et métriques. |
| **Partagé** | Équipe (Tous) | Docker Compose, Git Flow, Schémas | Déploiement de l'infrastructure globale, validation du schéma commun, tests end-to-end. |

---

## 5. Structure du Dépôt

```text
IL-15-SPAM-DETECTION/
├── .env.example                  # Template des variables d'environnement
├── .gitignore                    # Exclusions Git (données, logs, venv, secrets)
├── CONTRIBUTING.md               # Guide des conventions Git et travail en équipe
├── README.md                     # Documentation globale (ce fichier)
├── docker-compose.yml            # Emplacement de l'infrastructure commune
│
├── docs/                         # Documentation transverse
│   ├── architecture.md           # Architecture technique détaillée
│   ├── git-workflow.md           # Guide des branches et pull requests
│   └── schemas/
│       ├── message_schema.json   # Spécification JSON Schema formelle
│       └── message_schema.md     # Documentation détaillée et exemples JSON
│
├── 01-ingestion-kafka/           # Module Étudiant 1
├── 02-storage-hudi/              # Module Étudiant 2
├── 03-spark-ml/                  # Module Étudiant 3
├── 04-orchestration-dashboard/   # Module Étudiant 4
└── shared/                       # Code utilitaire partagé (validations, helpers)
```

---

## 6. Démarrage Rapide

### Prérequis
- Docker Desktop et Docker Compose (v2+)
- Git 2.40+
- Python 3.10+
- Java 11 ou 17 (pour exécutions locales Spark / Hudi)

### Configuration initiale
1. Cloner le repository et se positionner sur la branche d'intégration :
   ```bash
   git clone <URL_DU_REPOSITORY_GITHUB>
   cd IL-15-SPAM-DETECTION
   git checkout develop
   ```
2. Créer son fichier d'environnement local :
   ```bash
   cp .env.example .env
   ```
3. Consulter le [Guide de Contribution](CONTRIBUTING.md) avant d'entamer les développements sur sa branche `feature/*`.
