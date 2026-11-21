# Guide du Workflow Git - IL-15-SPAM-DETECTION

Ce document détaille les conventions de branches, les cycles de vie des fonctionnalités et les commandes recommandées pour les quatre étudiants travaillant sur le dépôt.

---

## 1. Arborescence des Branches

Le dépôt repose sur une hiérarchie stricte :

```text
main (stable / livrable final)
  ▲
  │ (Release / Soutenance finale)
develop (intégration continue)
  ▲
  ├── feature/ingestion           <-- Étudiant 1 (Kafka & Sources)
  ├── feature/storage             <-- Étudiant 2 (Hudi & Data Lake)
  ├── feature/spark-ml            <-- Étudiant 3 (Spark Streaming & MLlib)
  └── feature/airflow-dashboard   <-- Étudiant 4 (Airflow & Superset)
```

### Rôles des Branches
1. **`main`** :
   - Branche de référence absolue, toujours stable et exécutable.
   - Les commits directs y sont **strictement interdits**.
   - Seules les fusions depuis `develop` validées par l'ensemble de l'équipe sont admises.

2. **`develop`** :
   - Branche centrale d'intégration.
   - Reçoit le travail fusionné des 4 branches de fonctionnalités via Pull Requests.
   - Sert de base pour tester l'intégration de bout en bout du pipeline.

3. **Branches `feature/*`** :
   - Dédiées au travail individuel de chaque étudiant.
   - Ne doivent pas modifier les fichiers d'un autre module sans concertation préalable.

---

## 2. Aide-Mémoire des Commandes Git

### A. Cloner et préparer son environnement local
```bash
# Cloner le dépôt GitHub (une fois l'URL configurée)
git clone <URL_DU_REPO>
cd IL-15-SPAM-DETECTION

# Basculer sur develop
git checkout develop
```

### B. Créer et travailler sur sa branche de fonctionnalité
```bash
# Exemple pour l'Étudiant 1 :
git checkout develop
git pull origin develop
git checkout -b feature/ingestion

# Travailler et ajouter ses modifications
git add 01-ingestion-kafka/
git status

# Commiter avec un message explicite (Conventional Commits)
git commit -m "feat(ingestion): implementation du parseur SMS Spam Collection"
```

### C. Mettre à jour sa branche avec les nouveautés de l'équipe
Avant de pousser votre code ou d'ouvrir une PR, intégrez les dernières modifications de `develop` :
```bash
git checkout develop
git pull origin develop
git checkout feature/ingestion
git merge develop
# Résoudre d'éventuels conflits localement si nécessaire
```

### D. Pousser sa branche et créer une Pull Request
```bash
git push -u origin feature/ingestion
```
Ensuite, rendez-vous sur GitHub :
1. Cliquez sur **Compare & pull request**.
2. Sélectionnez **base : `develop`** et **compare : `feature/ingestion`**.
3. Remplissez la description des travaux réalisés.
4. Assignez un membre de l'équipe comme *Reviewer*.

---

## 3. Gestion des Conflits et Bonnes Pratiques

- **Modularité** : En respectant le découpage des répertoires (`01-ingestion-kafka`, `02-storage-hudi`, `03-spark-ml`, `04-orchestration-dashboard`), les risques de conflits de merge sont réduits à zéro sur le code métier.
- **Fichiers partagés (`docker-compose.yml`, `docs/`, `shared/`)** : Toute modification sur ces fichiers doit être discutée sur le canal de l'équipe avant création de la PR.
- **Règle des Pull Requests** : Au moins **une approbation** est nécessaire pour pouvoir merger une PR dans `develop`.
