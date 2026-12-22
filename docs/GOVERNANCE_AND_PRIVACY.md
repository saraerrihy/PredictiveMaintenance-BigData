# Gouvernance, sécurité et confidentialité

## Données et conformité

Le CSV est une télémétrie industrielle MetroPT, sans champs de nom, d'adresse
ou de contact identifiés dans son en-tête. Il contient cependant `gpsLong`,
`gpsLat`, `gpsSpeed` et `gpsQuality`. Des trajectoires de localisation peuvent
être indirectement identifiantes lorsqu'elles sont rapprochées d'autres
informations. Ne pas conclure automatiquement à l'absence de données
personnelles : confirmer la provenance, la finalité, la base légale et les
risques avec le responsable de données avant tout partage ou déploiement.

Mesures recommandées avant un usage au-delà de la démonstration locale :

- limiter l'accès aux données brutes et ne partager que les champs nécessaires;
- évaluer la suppression ou l'agrégation des coordonnées GPS, en particulier
  dans Silver/Gold;
- documenter la finalité, les catégories de données, les destinataires, la
  durée de conservation et les demandes de suppression applicables;
- effectuer une analyse d'impact si le traitement de localisation est
  susceptible de présenter un risque élevé.

## État technique observé

| Contrôle | État actuel |
|---|---|
| Secrets locaux | `.env` est ignoré par Git et `.env.example` ne contient que des valeurs à renseigner. |
| Ports HTTP locaux | Compose lie les interfaces backend, frontend, Airflow, Kafka et Kafka Connect à `127.0.0.1`. |
| Authentification API | Absente sur FastAPI et Kafka Connect; ne pas exposer ces ports à un réseau non fiable. |
| Kafka | Écoute locale/interne en PLAINTEXT, sans authentification ni chiffrement; configuration de développement uniquement. |
| MLflow | UI locale sans authentification; backend SQLite et artefacts conservés dans le volume Docker `mlflow_data`. Ne pas exposer hors de la machine. |
| Prometheus/Grafana | Interfaces liées à `127.0.0.1`; Prometheus conserve 15 jours de métriques API et Grafana utilise un mot de passe local à remplacer dans `.env`. |
| PostgreSQL Airflow | Identifiants de développement définis dans Compose; remplacer avant tout usage partagé. |
| CORS | Origines locales du dashboard uniquement; ce n'est pas un mécanisme d'authentification. |
| Données persistées | Kafka et PostgreSQL utilisent des volumes nommés; archives, Delta, données et modèles utilisent des dossiers du dépôt. |
| Rétention | Aucune purge automatique ou politique de conservation n'est implémentée. Les suppressions doivent être planifiées et approuvées avant déploiement. |
| Traçabilité | Bronze enregistre fichier source et heure d'ingestion; les événements Kafka ont un identifiant déterministe; un catalogue métier plus complet reste à faire. |

## Règles opérationnelles pour l'environnement local

- Ne jamais committer `.env`, les données brutes, archives Kafka ou modèles.
- Garder Airflow Fernet stable pendant la vie du volume PostgreSQL; sauvegarder
  la clé séparément et la protéger.
- Garder les ports liés à `127.0.0.1`; ajouter TLS, authentification, autorisation
  et gestion de secrets avant toute exposition distante.
- Définir une durée de rétention avant de purger `data/ingested`,
  `data/processed`, les modèles ou le volume Kafka.
- Les données `gpsLong`/`gpsLat` ne sont pas nécessaires à la détection
  actuelle du backend et doivent faire l'objet d'une décision de minimisation.

Ce document décrit les limites actuelles et les mesures de développement
locales; il ne constitue pas une attestation juridique de conformité RGPD.
