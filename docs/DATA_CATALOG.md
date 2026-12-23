# Catalogue des données

## Source MetroPT-3

| Propriété | Valeur constatée |
|---|---|
| Fichier local | `data/raw/dataset_train.csv` |
| Taille observée | 1 646 201 046 octets (~1,65 Go) |
| Source de référence | [UCI MetroPT-3](https://archive.ics.uci.edu/dataset/791/metropt%203%20dataset) |
| Provenance locale | Vérifiée par `python -m backend.ingestion.dataset_provenance` : 21 colonnes (`timestamp`, 17 signaux capteurs/vitesse, 3 métadonnées GPS), premier horodatage `2022-01-01 06:00:00`, SHA-256 préfixe (16 Mio) `5b7bc6ef51fafba955ce290024bfa158bfc0152692067a9ed64df5d85a1d380b`. |
| Format | CSV, une ligne par mesure horodatée |
| Rétention Git | Exclu de Git par `.gitignore`; à fournir localement |
| Labels de panne | Aucun label fiable n'a été vérifié dans le CSV; ne pas en déduire une prédiction de panne future. |

Le schéma ci-dessous a été lu depuis l'en-tête du fichier présent localement.
Spark traite les colonnes autres que `timestamp` comme des signaux numériques.
Les libellés de capteurs sont conservés sans leur attribuer une interprétation
physique supplémentaire non vérifiée.

| Colonne | Type de traitement courant | Catégorie / note |
|---|---|---|
| `timestamp` | Horodatage | Temps de mesure; converti en timestamp Spark. |
| `TP2`, `TP3`, `H1`, `DV_pressure`, `Reservoirs` | Numérique | Mesures de pression / réservoir par nom de signal. |
| `Oil_temperature`, `Flowmeter`, `Motor_current`, `Caudal_impulses` | Numérique | Mesures thermiques, de débit ou électriques par nom de signal. |
| `COMP`, `DV_eletric`, `Towers`, `MPG`, `LPS`, `Pressure_switch`, `Oil_level` | Numérique | Signaux d'état / équipement par nom de signal. |
| `gpsLong`, `gpsLat` | Numérique | Coordonnées de localisation; conserver avec précaution. |
| `gpsSpeed` | Numérique | Vitesse GPS; actuellement conservée dans les signaux. |
| `gpsQuality` | Numérique | Qualité GPS; actuellement conservée dans les lignes Silver. |

`backend/telemetry.py` exclut `gpsLong`, `gpsLat` et `gpsQuality` du modèle et
des résumés capteurs du backend. Le traitement Spark conserve ces colonnes
Silver et les agrège actuellement dans Gold; leur minimisation reste à décider.

## Événements Kafka normalisés

Le consommateur écrit les archives dans
`data/ingested/YYYY-MM-DD/events.jsonl`. Chaque événement comporte :

| Champ | Description |
|---|---|
| `event_id` | SHA-256 déterministe du timestamp et des valeurs capteurs pour les lignes CSV FileStream sans identifiant fourni. |
| `timestamp` | Horodatage source. |
| `source` | Origine déclarée, par exemple `metropt_kafka_connect`. |
| `sensors` | Objet de mesures numériques; les valeurs CSV vides deviennent `null`. |

Les messages illisibles sont écrits séparément dans
`data/ingested/dead-letter/events.jsonl`. Le consommateur valide les offsets
après l'écriture durable du lot.

## Couches Delta actuelles

| Couche | Contenu observé | Provenance / qualité |
|---|---|---|
| Bronze | Source brute enrichie de `event_id`, `_source_file` et `_ingested_at`. | Insert-only avec `MERGE` Delta sur `event_id`; les événements déjà ingérés ne sont pas réécrits lors d'une reprise. |
| Silver | Timestamps valides, identifiant stable `event_id`, signaux castés en numérique et `event_date`. | Les attentes GX portent notamment sur les timestamps non nuls. |
| Gold (`gold`) | Une ligne par date avec `record_count` et moyenne, min, max, écart-type par signal, produite par `backend/processing/analytics_sql.py` (Spark SQL). | Les attentes GX contrôlent l'unicité des dates et les comptes positifs. |
| Gold horaire (`gold_hourly`) | Agrégats horaires (`event_date`, `event_hour`, `record_count`, `window_start`, `window_end`, moyenne/min/max par capteur). | Les attentes GX contrôlent `record_count >= 1` et `event_hour` entre 0 et 23. |
| Gold profil capteurs (`gold_sensor_summary`) | Synthèse statistique par capteur (`valid_count`, `null_count`, `null_rate`, moyenne, écart-type, min, max, P50, P95, P99). | Les attentes GX contrôlent l'unicité de `sensor_name` et `null_rate` entre 0 et 1. |
| Gold duty cycle (`gold_duty_cycle`) | Taux d'activation journalier des indicateurs binaires du compresseur (`COMP`, `DV_eletric`, `Towers`, `MPG`, `LPS`, `Pressure_switch`, `Oil_level`, `Caudal_impulses`). | Généré automatiquement dès que ces colonnes sont présentes dans Silver. |

Les identifiants absents sont dérivés de façon déterministe du contenu source.
Bronze utilise un `MERGE` Delta insert-only sur `event_id` pour éviter les
doublons lors des reprises. Une table Bronze préexistante sans `event_id`
nécessite une migration explicite; elle n'est pas écrasée automatiquement.
Silver/Gold sont recalculées après validation GX. Le traitement ETL persiste
les couches Delta sous `data/processed/` et le rapport de qualité sous
`data/processed/quality.json`.
## Catalogue final (métadonnées structurées)

Généré le 2026-12-23T14:48:32.741145+00:00. Source machine : `docs/metadata_catalog.json`.

| Colonne | Rôle | Sensible |
|---|---|---|
| `timestamp` | timestamp | non |
| `TP2` | sensor | non |
| `TP3` | sensor | non |
| `H1` | sensor | non |
| `DV_pressure` | sensor | non |
| `Reservoirs` | sensor | non |
| `Oil_temperature` | sensor | non |
| `Flowmeter` | sensor | non |
| `Motor_current` | sensor | non |
| `Caudal_impulses` | binary_flag | non |
| `COMP` | binary_flag | non |
| `DV_eletric` | binary_flag | non |
| `Towers` | binary_flag | non |
| `MPG` | binary_flag | non |
| `LPS` | binary_flag | non |
| `Pressure_switch` | binary_flag | non |
| `Oil_level` | binary_flag | non |
| `gpsLong` | gps_metadata | oui |
| `gpsLat` | gps_metadata | oui |
| `gpsSpeed` | gps_metadata | oui |
| `gpsQuality` | gps_metadata | oui |

| Couche | Chemin | Format | Clé |
|---|---|---|---|
| Bronze | `data/processed/bronze` | Delta | event_id |
| Silver | `data/processed/silver` | Delta | event_id |
| Gold daily | `data/processed/gold` | Delta | event_date |
| Gold hourly | `data/processed/gold_hourly` | Delta | event_date, event_hour |
| Gold sensor summary | `data/processed/gold_sensor_summary` | Delta | sensor_name |
| Gold duty cycle | `data/processed/gold_duty_cycle` | Delta | event_date |
| BI snapshot | `data/analytics/gold_bi.db` | SQLite | - |

### Registre RGPD simplifié

| ID | Activité | Base légale | Rétention (j) |
|---|---|---|---|
| ROPA-01 | Ingestion télémétrie MetroPT via Kafka Connect | Intérêt légitime (art. 6.1.f) - à confirmer par le responsable | 30 |
| ROPA-02 | Transformation Bronze/Silver/Gold et analytics | Intérêt légitime (art. 6.1.f) - à confirmer | 90 |
| ROPA-03 | Entraînement et scoring MLlib | Intérêt légitime (art. 6.1.f) - à confirmer | 365 |
