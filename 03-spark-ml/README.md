# Module 03 : Traitement Distribué, Spark MLlib & Structured Streaming

**Responsable : Étudiant 3**  
**Branche Git : `feature/spark-ml`**

---

## 1. Objectifs du Module

Ce module constitue le moteur d'analyse et de détection intelligente du projet. Il combine l'apprentissage automatique distribué (Spark MLlib) pour entraîner des classifieurs de détection de spam et le streaming temps réel (Spark Structured Streaming) pour scorer les flux de messages en continu.

---

## 2. Périmètre Technique & Responsabilités

1. **Pipeline de Machine Learning (Spark MLlib - Batch)** :
   - Filtrage des données d'entraînement : utilisation stricte des enregistrements où `label IS NOT NULL` (notamment `SMS Spam Collection` et éventuels sous-ensembles annotés).
   - Prétraitement textuel :
     - Nettoyage et normalisation du texte (`RegexTokenizer`).
     - Suppression des mots vides (`StopWordsRemover`).
     - Vectorisation : TF-IDF (`HashingTF` / `CountVectorizer` + `IDF`) ou embeddings.
   - Entraînement de classifieurs : Naive Bayes, Logistic Regression, Random Forest.
   - Évaluation et validation croisée : Métriques Precision, Recall, F1-Score, ROC-AUC.
   - Sérialisation et sauvegarde du modèle entraîné dans `models/`.
2. **Inférence Temps Réel (Spark Structured Streaming)** :
   - Consommation continue du topic Kafka **`messages`**.
   - Parsing du schéma JSON commun.
   - Chargement dynamique du modèle Spark ML pré-entraîné.
   - Calcul de la prédiction (`prediction: 0=ham, 1=spam`) et du score de probabilité.
   - Écriture des résultats (vers une table analytique ou un sink de streaming).
3. **Analyses Spark SQL & DataFrames** :
   - Requêtes d'agrégation, calculs de distributions de spams par heure, par source et détection des motifs récurrents.

---

## 3. Structure du Répertoire

```text
03-spark-ml/
├── README.md               # Ce fichier
├── requirements.txt        # Dépendances Python (pyspark, numpy, etc.)
├── batch_training/         # Scripts d'entraînement batch & pipeline NLP
│   └── .gitkeep
├── streaming_inference/    # Jobs Spark Structured Streaming (scoring temps réel)
│   └── .gitkeep
├── models/                 # Emplacement pour les modèles Spark ML sérialisés (exclus de Git)
│   └── .gitkeep
└── tests/                  # Tests unitaires des transformers et modèles
    └── .gitkeep
```

---

## 4. Instructions pour Démarrer

1. Activer votre environnement virtuel Python :
   ```bash
   python -m venv venv
   source venv/bin/activate  # ou .\venv\Scripts\Activate sous Windows PowerShell
   ```
2. Installer les dépendances :
   ```bash
   pip install -r requirements.txt
   ```
3. Exécuter le pipeline d'entraînement batch pour produire le premier modèle dans `models/`.
4. Lancer le job de Structured Streaming pointant vers le topic Kafka `messages`.
