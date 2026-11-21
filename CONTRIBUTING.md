# Guide de Contribution - Projet IL-15-SPAM-DETECTION

Bienvenue sur le guide de contribution du projet **IL-15-SPAM-DETECTION** (Master 2 Big Data).  
Ce document formalise les règles de collaboration, les conventions Git et les bonnes pratiques à respecter par les quatre membres de l'équipe.

---

## 1. Répartition des Rôles et Responsabilités

| Membre | Module | Responsabilités principales | Branche dédiée |
|---|---|---|---|
| **Étudiant 1** | `01-ingestion-kafka` | Ingestion des sources (SMS Spam Collection, Enron), producteurs Python, publication dans le topic Kafka `messages`. | `feature/ingestion` |
| **Étudiant 2** | `02-storage-hudi` | Ingestion et persistance dans le Data Lake (couche Bronze), configuration et gestion des tables Apache Hudi (ACID, commits, partitions). | `feature/storage` |
| **Étudiant 3** | `03-spark-ml` | Traitement Spark SQL/DataFrames, pipeline d'entraînement Spark MLlib, inférence temps réel via Spark Structured Streaming. | `feature/spark-ml` |
| **Étudiant 4** | `04-orchestration-dashboard` | Orchestration des pipelines via Apache Airflow (DAGs de réentraînement/maintenance) et tableaux de bord Apache Superset (KPIs, alertes). | `feature/airflow-dashboard` |
| **Équipe (Tous)** | `docker-compose.yml`, `docs/`, `shared/` | Infrastructure conteneurisée unifiée, validation du schéma JSON partagé, intégration de bout en bout. | Revue collective / PRs |

---

## 2. Stratégie de Branches Git (Git Flow Adapté)

Nous utilisons une version allégée et rigoureuse du Git Flow :

```text
main (Production / Rendu stable)
  │
  └── develop (Branche d'intégration continue)
        ├── feature/ingestion           (Étudiant 1)
        ├── feature/storage             (Étudiant 2)
        ├── feature/spark-ml            (Étudiant 3)
        └── feature/airflow-dashboard   (Étudiant 4)
```

### Règles Fondamentales
1. **Interdiction formelle de pousser directement sur `main` ou `develop`**.
2. Chaque étudiant développe exclusivement sur sa branche `feature/*` (ou sous-branche dédiée du type `feature/ingestion-sms-producer`).
3. Toute intégration vers `develop` doit faire l'objet d'une **Pull Request (PR)**.
4. Une PR doit être relue et approuvée par au moins **un autre membre de l'équipe** avant fusion.
5. La branche `main` ne reçoit de commits que lors des releases majeures ou du rendu final par merge depuis `develop`.

---

## 3. Workflow Quotidien

### A. Démarrer une session de travail
Avant toute modification locale, synchronisez votre branche avec `develop` :
```bash
git checkout develop
git pull origin develop
git checkout feature/<nom-de-votre-feature>
git merge develop
```

### B. Commandes pour créer ou basculer sur sa branche
```bash
# Étudiant 1 :
git checkout -b feature/ingestion develop

# Étudiant 2 :
git checkout -b feature/storage develop

# Étudiant 3 :
git checkout -b feature/spark-ml develop

# Étudiant 4 :
git checkout -b feature/airflow-dashboard develop
```

### C. Soumettre son travail via Pull Request
1. Pousser la branche de travail sur GitHub :
   ```bash
   git push origin feature/<votre-feature>
   ```
2. Ouvrir une **Pull Request** sur GitHub :
   - Base branch : `develop`
   - Compare branch : `feature/<votre-feature>`
   - Titre explicite et description des changements.
3. Demander une revue à vos pairs.
4. Une fois validée, effectuer un merge (avec *Squash and Merge* ou *Rebase and Merge* selon consensus).

---

## 4. Conventions de Commits (Conventional Commits)

Les messages de commit doivent être clairs, rédigés en français ou anglais, et suivre la structure :

```text
<type>(<périmètre>): <description courte et concise>

[Corps optionnel expliquant le pourquoi]
```

### Types autorisés :
- `feat` : Ajout d'une nouvelle fonctionnalité (ex: `feat(kafka): ajout du producteur pour SMS Spam Collection`).
- `fix` : Correction d'un bug (ex: `fix(hudi): correction du type d'ingestion_time`).
- `docs` : Modification de documentation (ex: `docs(schema): ajout des exemples Enron`).
- `refactor` : Refactorisation de code sans changement fonctionnel (ex: `refactor(spark): factorisation des transformers ML`).
- `test` : Ajout ou modification de tests unitaires (ex: `test(ingestion): validation du schéma JSON`).
- `chore` : Tâches d'infrastructure, dépendances ou configuration (ex: `chore(docker): mise a jour de l'image Superset`).

---

## 5. Règle d'Or : Respect du Schéma Partagé et Datasets

- **Contrat d'interface strict** : Aucun étudiant ne doit modifier le format des messages JSON échangés via le topic Kafka `messages` sans accord unanime de l'équipe. Consultez [`docs/schemas/message_schema.md`](docs/schemas/message_schema.md).
- **Pas de gros fichiers dans Git** : Les datasets (`SMS Spam Collection`, `Enron Email Dataset`), les logs et les modèles Spark volumineux ne doivent **JAMAIS** être commités dans le dépôt. Le fichier `.gitignore` est configuré pour vous protéger, veillez à ne pas le contourner avec `git add -f`.
- **Fichiers secrets** : Ne jamais commiter de mot de passe, clé d'API ou fichier `.env`. Utilisez toujours `.env.example` pour documenter de nouvelles variables d'environnement.
