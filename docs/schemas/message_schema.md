# Spécification du Schéma JSON Partagé

Ce document décrit le contrat d'interface commun et obligatoire utilisé sur le topic Apache Kafka unique : **`messages`**.  
Tous les producteurs (Étudiant 1) doivent respecter scrupuleusement cette structure, et tous les consommateurs (Étudiants 2 et 3) s'appuient sur cette garantie de type.

La définition formelle JSON Schema est disponible dans [`message_schema.json`](message_schema.json).

---

## 1. Description des Champs

| Champ | Type | Nullable ? | Description |
|---|---|---|---|
| `message_id` | `string` | **Non** | Identifiant unique généré lors de l'ingestion (UUID v4 conseillé). Utilisé comme Record Key pour Apache Hudi. |
| `source` | `string` | **Non** | Enumération restreinte : `"sms_spam_collection"` ou `"enron_email_dataset"`. Sert de champ de partitionnement potentiel. |
| `sender` | `string` | **Oui** | Adresse e-mail ou numéro d'expéditeur. Vaut `null` si absent du dataset brut. |
| `recipient` | `string` | **Oui** | Adresse e-mail ou numéro du destinataire. Vaut `null` si non disponible. |
| `subject` | `string` | **Oui** | Sujet du message. Renseigné pour les e-mails Enron, `null` pour les SMS. |
| `text` | `string` | **Non** | Contenu textuel complet à analyser pour la détection de spam. |
| `label` | `string` | **Oui** | Valeurs admises : `"spam"`, `"ham"`, ou `null`. |
| `event_time` | `string` | **Oui** | Date d'origine du message au format ISO 8601 UTC (`YYYY-MM-DDTHH:MM:SSZ`). `null` si absente. |
| `ingestion_time` | `string` | **Non** | Horodatage précis d'injection dans Kafka en UTC ISO 8601 (ex: `2026-11-21T21:00:00Z`). Utilisé pour le precombining Hudi. |

---

## 2. Règles Métier Importantes

### A. SMS Spam Collection
- La source est obligatoirement `"sms_spam_collection"`.
- Le champ `subject` vaut systématiquement `null`.
- Le champ `label` est renseigné avec certitude : `"spam"` ou `"ham"`.
- `event_time` peut valoir `null` si le dataset ne fournit pas de timestamp d'émission exact.

### B. Enron Email Dataset
- La source est obligatoirement `"enron_email_dataset"`.
- Les champs `sender`, `recipient` et `subject` sont généralement extraits des en-têtes d'e-mail.
- **Règle fondamentale** : Les e-mails Enron **ne doivent pas** être considérés automatiquement comme `ham` ou `spam`. Par défaut, leur `label` doit valoir `null` (message non étiqueté). Seuls des e-mails ayant fait l'objet d'un sous-échantillonnage explicitement annoté peuvent avoir `"spam"` ou `"ham"`.

---

## 3. Exemples Concrets de Messages

### Exemple 1 : Message issu de SMS Spam Collection (Spam)
```json
{
  "message_id": "c3b8a1f4-3d44-42b5-829d-488f24b22c71",
  "source": "sms_spam_collection",
  "sender": "+447808722275",
  "recipient": null,
  "subject": null,
  "text": "URGENT! You have won a 1 week FREE membership in our £100,000 Prize Draw! Call 09061743811 NOW to claim.",
  "label": "spam",
  "event_time": null,
  "ingestion_time": "2026-11-21T21:10:00Z"
}
```

### Exemple 2 : Message issu de SMS Spam Collection (Ham)
```json
{
  "message_id": "a90104e8-8b92-4f35-bca4-d19e913a48e7",
  "source": "sms_spam_collection",
  "sender": "John",
  "recipient": null,
  "subject": null,
  "text": "Hey, are we still meeting at the library around 4pm?",
  "label": "ham",
  "event_time": null,
  "ingestion_time": "2026-11-21T21:10:05Z"
}
```

### Exemple 3 : E-mail issu du dataset Enron (Label inconnu / null)
```json
{
  "message_id": "8e3c1b65-4f08-4e12-b184-7a354bbad930",
  "source": "enron_email_dataset",
  "sender": "phillip.allen@enron.com",
  "recipient": "ina.rangel@enron.com",
  "subject": "Re: West Power Trading Schedule update",
  "text": "Please find attached the latest schedule for next week. Let me know if there are any discrepancies with the gas desk.",
  "label": null,
  "event_time": "2001-10-16T14:32:00Z",
  "ingestion_time": "2026-11-21T21:10:10Z"
}
```

---

## 4. Utilisation par chaque Module

1. **Module `01-ingestion-kafka` (Étudiant 1)** :
   - Valide chaque message avec une classe Pydantic ou un schéma Avro/JSON avant envoi.
   - Rejette ou loggue les messages mal formés dans un topic Dead-Letter-Queue si nécessaire.
2. **Module `02-storage-hudi` (Étudiant 2)** :
   - Mappe `message_id` en `recordKey`.
   - Mappe `ingestion_time` en `precombineKey`.
   - Partitionne la table Bronze par `source` ou par date (`event_time` / `ingestion_time`).
3. **Module `03-spark-ml` (Étudiant 3)** :
   - Entraîne les modèles uniquement sur les enregistrements où `label IS NOT NULL`.
   - En streaming, infère sur tous les messages entrants et produit des prédictions enrichies (`prediction: 0|1`, `confidence: float`).
4. **Module `04-orchestration-dashboard` (Étudiant 4)** :
   - Requête les tables pour agréger le volume par `source`, le taux de messages sans label vs étiquetés, et la distribution temporelle.
