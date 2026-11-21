# Module 02 : Data Lake Bronze & Apache Hudi

**Responsable : Étudiant 2**  
**Branche Git : `feature/storage`**

---

## 1. Objectifs du Module

Ce module met en œuvre la persistance fiable et transactionnelle des flux de messages au sein de la couche **Bronze** du Data Lake en utilisant **Apache Hudi**. Il assure l'ingestion continue depuis le topic Kafka `messages` avec des garanties ACID, la gestion des schémas et le partitionnement.

---

## 2. Périmètre Technique & Responsabilités

1. **Consommation du Topic Kafka** :
   - Ingestion continue depuis le topic unique **`messages`**.
   - Utilisation de Hudi DeltaStreamer ou d'un job de streaming Spark Hudi.
2. **Configuration de la Table Hudi Bronze (`bronze_messages`)** :
   - Type de table : `COPY_ON_WRITE` (ou `MERGE_ON_READ` selon les besoins de latence d'écriture).
   - Format de stockage sous-jacent : Apache Parquet.
   - Définition des clés :
     - **Record Key** : `message_id` (garantit l'unicité et le dédoublonnage).
     - **Precombine Key** : `ingestion_time` (gestion des commits les plus récents).
     - **Partition Path** : `source` (ou hiérarchie par date `year/month/day`).
3. **Fonctionnalités Lakehouse à Exploiter** :
   - Support des transactions ACID et isolation des lectures/écritures.
   - Time-Travel (interrogation de l'état de la table à un instant T).
   - Compaction et nettoyage des métadonnées (`.hoodie`).

---

## 3. Structure du Répertoire

```text
02-storage-hudi/
├── README.md               # Ce fichier
├── configs/                # Fichiers de configuration Hudi (.properties, Hudi DeltaStreamer)
│   └── .gitkeep
├── scripts/                # Scripts d'ingestion, d'initialisation de table et de maintenance
│   └── .gitkeep
└── data-lake/              # Répertoire local de stockage des tables Hudi (exclu de Git)
    └── .gitkeep
```

---

## 4. Instructions pour Démarrer

1. S'assurer que Java 11 ou 17 et Apache Spark sont configurés ou utiliser les conteneurs Docker.
2. Vérifier les chemins de stockage et variables dans `.env` (`HUDI_BASE_PATH`, `HUDI_TABLE_NAME`).
3. Tester la connexion au broker Kafka local et au topic `messages`.
