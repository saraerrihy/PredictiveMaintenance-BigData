# Architecture technique

## État réellement déployé

```mermaid
flowchart LR
    CSV["MetroPT-3 CSV local"]
    Stage["Staging non destructif"]
    Connect["Kafka Connect FileStream"]
    Kafka["Kafka KRaft<br/>metropt.telemetry.raw"]
    Airflow["Airflow DAG"]
    Archive["JSONL par jour"]
    Spark["Spark + Delta Lake"]
    Bronze["Bronze"]
    Silver["Silver + contrôles GX"]
    Gold["Gold<br/>agrégats journaliers"]
    MLLib["Spark MLlib<br/>KMeans + distance"]
    SparkScores["Modèle MLlib + scores Delta"]
    MLflow["MLflow<br/>expériences + artefacts"]
    Api["FastAPI<br/>score CSV ou JSONL"]
    SklearnModel["Isolation Forest<br/>scikit-learn"]
    Ui["React dashboard"]
    Prometheus["Prometheus"]
    Grafana["Grafana"]

    CSV --> Stage --> Connect --> Kafka
    Kafka --> Airflow --> Archive --> Spark
    Spark --> Bronze --> Silver --> Gold
    Silver --> MLLib --> SparkScores
    MLLib --> MLflow
    CSV --> Api
    Archive --> Api
    SklearnModel --> Api --> Ui
    Api -->|"métriques HTTP"| Prometheus --> Grafana
```

Le connecteur FileStream est fourni par Apache Kafka. Il lit un fichier à la fois
et publie ses lignes texte; le consommateur Python les valide et les normalise
en événements JSONL. L'enregistrement de la source est manuel afin d'éviter de
lancer par défaut le rejeu du CSV local d'environ 1,65 Go. Il s'agit de
télémétrie historique rejouée, pas de données provenant de capteurs en direct.

Le DAG `metropt_spark_batch_etl` archive les messages Kafka jusqu'au délai
d'inactivité configuré, puis traite les archives si elles existent. En leur
absence, il conserve le traitement CSV batch historique. Spark écrit Bronze,
Silver et Gold en Delta; la publication de Silver/Gold est bloquée si les
attentes Great Expectations échouent.

## Limites d'intégration actuelles

- Les nouveaux endpoints `GET /api/analytics/gold`, `GET /api/analytics/quality`
  et `GET /api/model/spark-mllib/predictions` lisent directement les tables
  Delta Lake (via `backend/processing/delta_reader.py` + PyArrow, sans JVM) et
  le rapport Great Expectations; la vue **Lakehouse** du tableau de bord React
  les affiche. Le scoring interactif principal (`GET /api/dashboard`) reste
  fondé sur *Isolation Forest* (scikit-learn) et le CSV/JSONL pour une réponse
  temps réel sur l'échantillon récent.
- La couche Gold regroupe maintenant les métriques journalières (`gold`),
  horaires (`gold_hourly`), le profil statistique par capteur
  (`gold_sensor_summary`) et les taux d'activation des signaux binaires
  (`gold_duty_cycle`) via `backend/processing/analytics_sql.py`.
- Prometheus/Grafana collectent les métriques HTTP/processus de l'API ainsi que
  les jauges plateforme (`pm_kafka_archived_events`,
  `pm_kafka_dead_letter_events`, `pm_gold_available`, `pm_quality_passed`,
  `pm_spark_mllib_available`). Un exporteur Kafka (`--profile monitoring-full`)
  et **Apache Superset** (`--profile bi`) sont configurés en profils Compose
  optionnels.
- Le rejeu complet de 1,65 Go via Airflow/Kafka/Spark et l'exécution de bout
  en bout des conteneurs restent à déclencher manuellement lorsqu'on souhaite
  générer les artefacts Delta/MLlib/MLflow complets. Aucun label de panne
  fiable n'est présent dans le CSV local : les modèles restent non supervisés.

## Justification Kappa et Medallion

Kafka permet de rejouer le fichier MetroPT pour valider l'ingestion et le
traitement streaming. Les archives JSONL permettent ensuite de retraiter les
événements avec Spark. La couche Bronze conserve les données brutes et les
marqueurs de provenance; Silver normalise les mesures et porte la validation;
Gold expose les agrégats journaliers. L'architecture est une base Kappa +
Medallion en cours de finalisation, et non une acquisition industrielle
temps réel déjà opérationnelle.
