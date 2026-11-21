# Module 01 : Ingestion des Données & Apache Kafka

**Responsable : Étudiant 1**  
**Branche Git : `feature/ingestion`**

---

## 1. Objectifs du Module

Ce module constitue le point d'entrée de la plateforme Big Data. Il est chargé d'extraire les messages depuis les deux sources autorisées, de normaliser les données selon le contrat JSON partagé et de les publier en streaming sur le topic Apache Kafka.

---

## 2. Périmètre Technique & Responsabilités

1. **Sources de Données Prises en Charge** :
   - **SMS Spam Collection** :
     - Format original : texte tabulé (`label \t text`).
     - Normalisation : `source` fixé à `"sms_spam_collection"`, `subject` à `null`, `label` à `"spam"` ou `"ham"`.
   - **Enron Email Dataset** :
     - Format original : fichiers bruts RFC 822 / MIME (en-têtes et corps).
     - Normalisation : extraction de `sender`, `recipient`, `subject`, `text`, `event_time`.
     - **Important** : Le champ `label` doit valoir `null` par défaut (les e-mails Enron ne sont pas pré-classifiés en spam).
2. **Topic Kafka Obligatoire** :
   - Tous les messages doivent être émis sur le topic nommé exclusivement **`messages`**.
3. **Validation des Schémas** :
   - Validation stricte de chaque message émis via Pydantic ou JSON Schema (voir `../docs/schemas/message_schema.json`).
4. **Producteurs Python** :
   - Écriture de scripts producteurs configurables (fréquence d'émission, simulation de flux temps réel, gestion des accusés de réception Kafka).

---

## 3. Structure du Répertoire

```text
01-ingestion-kafka/
├── README.md               # Ce fichier
├── requirements.txt        # Dépendances Python (confluent-kafka, pydantic, etc.)
├── config/                 # Paramètres de connexion Kafka & configurations
│   └── .gitkeep
├── datasets/               # Emplacement local pour déposer les datasets bruts
│   └── .gitkeep            # (ATTENTION : exclus du commit via .gitignore)
├── producers/              # Scripts des producteurs Kafka
│   └── .gitkeep
└── tests/                  # Tests unitaires et d'intégration du producteur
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
3. Télécharger manuellement les datasets dans le dossier `datasets/` (ceux-ci sont ignorés par Git).
4. Configurer les variables d'environnement dans le fichier `.env` à la racine.
