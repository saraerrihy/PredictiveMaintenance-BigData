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
| Authentification API | FastAPI : jeton optionnel `API_AUTH_TOKEN` (`Authorization: Bearer <token>` ou `X-API-Key`) sur toutes les routes sauf `/api/health`, `/metrics`, `/docs`, `/openapi.json`, `/redoc`. Kafka Connect : Basic auth REST activée dès que `KAFKA_CONNECT_USER` et `KAFKA_CONNECT_PASSWORD` sont définis dans `.env` (extension `BasicAuthSecurityRestExtension`); `register_file_source.py` envoie automatiquement l'en-tête `Authorization`. |
| Kafka | Écoute locale/interne en PLAINTEXT, sans authentification ni chiffrement; configuration de développement uniquement. |
| MLflow | UI locale sans authentification; backend SQLite et artefacts conservés dans le volume Docker `mlflow_data`. Ne pas exposer hors de la machine. |
| Prometheus/Grafana | Interfaces liées à `127.0.0.1`; Prometheus conserve 15 jours de métriques API et Grafana utilise un mot de passe local à remplacer dans `.env`. |
| PostgreSQL Airflow | Identifiants de développement définis dans Compose; remplacer avant tout usage partagé. |
| CORS | Origines locales du dashboard uniquement; ce n'est pas un mécanisme d'authentification. |
| Données persistées | Kafka et PostgreSQL utilisent des volumes nommés; archives, Delta, données et modèles utilisent des dossiers du dépôt. |
| Rétention | Politique versionnée dans `docs/retention-policy.json`; outil `python -m backend.governance.retention plan` (par défaut, sans suppression) puis `execute --confirm` (audit dans `data/retention/audit.jsonl`). Purge des alertes résolues via `--alerts-only`. Aucune purge automatique n'est déclenchée. |
| Traçabilité | Bronze enregistre fichier source et heure d'ingestion; événements Kafka à identifiant déterministe; catalogue structuré `docs/metadata_catalog.json` généré par `python -m backend.governance.metadata_catalog`, exposé par `GET /api/governance/catalog`. |
| Conformité technique | `python -m backend.governance.compliance_check --strict` vérifie ports locaux, auth Kafka Connect, hygiène `.env`, rétention, minimisation GPS, auth API, secrets et suivi Git. |

## Règles opérationnelles pour l'environnement local

- Ne jamais committer `.env`, les données brutes, archives Kafka ou modèles.
- Garder Airflow Fernet stable pendant la vie du volume PostgreSQL; sauvegarder
  la clé séparément et la protéger.
- Garder les ports liés à `127.0.0.1`; ajouter TLS, authentification, autorisation
  et gestion de secrets avant toute exposition distante.
- Valider les durées de `docs/retention-policy.json` avec le responsable de données avant toute purge réelle; toujours exécuter `plan` d'abord.
- Définir `KAFKA_CONNECT_PASSWORD` (et `KAFKA_CONNECT_USER`) dans `.env` pour protéger l'API REST Connect.
- Les données `gpsLong`/`gpsLat` ne sont pas nécessaires à la détection
  actuelle du backend et doivent faire l'objet d'une décision de minimisation.

Ce document décrit les limites actuelles et les mesures de développement
locales; il ne constitue pas une attestation juridique de conformité RGPD.
