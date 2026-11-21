# Module 04 : Orchestration (Airflow) & Visualisation (Superset)

**Responsable : Étudiant 4**  
**Branche Git : `feature/airflow-dashboard`**

---

## 1. Objectifs du Module

Ce module pilote l'automatisation des pipelines de données et assure la valorisation analytique du projet. Il intègre **Apache Airflow** pour orchestrer les tâches récurrentes (réentraînement, contrôles qualité, compactage) et **Apache Superset** pour concevoir des tableaux de bord interactifs de surveillance des spams.

---

## 2. Périmètre Technique & Responsabilités

1. **Orchestration avec Apache Airflow** :
   - Conception des DAGs (Directed Acyclic Graphs) pour :
     - Déclencher le réentraînement périodique du modèle Spark MLlib sur les données accumulées dans Hudi.
     - Valider les métriques de performance avant mise en production du modèle.
     - Lancer des contrôles de qualité de données (détection d'anomalies, volume de messages sans label, etc.).
     - Coordonner la compaction ou le nettoyage des tables Hudi.
   - Utilisation d'opérateurs standards (`BashOperator`, `PythonOperator`, `SparkSubmitOperator` ou `DockerOperator`).
2. **Visualisation & Restitution avec Apache Superset** :
   - Connexion aux sources de données (PostgreSQL, Trino/Hive/Spark SQL, ou tables d'agrégation).
   - Création de tableaux de bord de supervision :
     - **KPIs globaux** : Volume total de messages traités, ratio Spam / Ham global.
     - **Analyse par source** : Comparaison du volume et des caractéristiques entre `sms_spam_collection` et `enron_email_dataset`.
     - **Analyse temporelle** : Pics d'activité par jour et par heure.
     - **Top expéditeurs suspects** : Classement des émetteurs fréquents de spams.
     - **Performance des modèles** : Matrice de confusion, F1-Score et évolution dans le temps.
   - Sauvegarde et export des tableaux de bord (fichiers JSON/YAML de dashboards as code).

---

## 3. Structure du Répertoire

```text
04-orchestration-dashboard/
├── README.md               # Ce fichier
├── airflow/
│   ├── dags/               # Définition des DAGs Airflow (.py)
│   │   └── .gitkeep
│   └── plugins/            # Plugins et opérateurs Airflow personnalisés
│       └── .gitkeep
└── superset/
    ├── dashboards/         # Exports JSON / YAML des dashboards Superset
    │   └── .gitkeep
    └── datasources/        # Fichiers de configuration des connexions et datasets
        └── .gitkeep
```

---

## 4. Instructions pour Démarrer

1. S'assurer que les services PostgreSQL, Airflow et Superset sont configurés dans `.env`.
2. Développer les DAGs dans `airflow/dags/`.
3. Configurer les sources de données dans Superset (interface web sur le port `8088`).
4. Exporter les tableaux de bord finalisés dans `superset/dashboards/` pour versionnage.
