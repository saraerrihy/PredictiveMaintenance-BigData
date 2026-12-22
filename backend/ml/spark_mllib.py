"""Train a deterministic, unsupervised Spark MLlib anomaly model."""

import argparse
from datetime import datetime, timezone
import json
import math
import os
from pathlib import Path

from backend.processing.spark_etl import _create_spark_session
from backend.telemetry import NON_SENSOR_COLUMNS


ROOT = Path(__file__).resolve().parents[2]
DEFAULT_SILVER_PATH = Path(os.getenv("PROCESSED_DATA_PATH", str(ROOT / "data" / "processed"))) / "silver"
DEFAULT_MODEL_PATH = Path(os.getenv("SPARK_MLLIB_MODEL_PATH", str(ROOT / "models" / "spark_mllib" / "pipeline")))
DEFAULT_PREDICTIONS_PATH = Path(
    os.getenv("SPARK_MLLIB_PREDICTIONS_PATH", str(ROOT / "data" / "predictions" / "spark_mllib"))
)


def train_spark_mllib(
    silver_path: str | Path = DEFAULT_SILVER_PATH,
    model_path: str | Path = DEFAULT_MODEL_PATH,
    predictions_path: str | Path = DEFAULT_PREDICTIONS_PATH,
    *,
    k: int = 3,
    validation_fraction: float = 0.2,
    anomaly_quantile: float = 0.99,
    tracking_uri: str | None = None,
    experiment_name: str | None = None,
) -> dict:
    """Fit KMeans on Silver and flag unusually distant held-out observations."""
    if k < 2:
        raise ValueError("k must be at least 2.")
    if not 0 < validation_fraction < 0.5:
        raise ValueError("validation_fraction must be between 0 and 0.5.")
    if not 0.5 <= anomaly_quantile < 1:
        raise ValueError("anomaly_quantile must be between 0.5 and 1.")
    if not Path(silver_path).exists():
        raise FileNotFoundError(f"Silver Delta table not found: {silver_path}")
    tracking_uri = tracking_uri or os.getenv("MLFLOW_TRACKING_URI")
    if not tracking_uri:
        raise ValueError("MLFLOW_TRACKING_URI must be configured to record the training run.")
    experiment_name = experiment_name or os.getenv("MLFLOW_EXPERIMENT_NAME", "metropt-anomaly")
    import mlflow

    from pyspark.ml import Pipeline
    from pyspark.ml.clustering import KMeans
    from pyspark.ml.feature import Imputer, StandardScaler, VectorAssembler
    from pyspark.sql.functions import (
        abs as spark_abs,
        avg,
        col,
        isnan,
        lit,
        sum as spark_sum,
        udf,
        when,
    )
    from pyspark.sql.types import DoubleType, NumericType

    spark = _create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    try:
        source = spark.read.format("delta").load(str(silver_path))
        numeric_columns = [
            field.name
            for field in source.schema.fields
            if isinstance(field.dataType, NumericType)
            and field.name not in NON_SENSOR_COLUMNS
            and field.name not in {"event_date"}
        ]
        if not numeric_columns:
            raise ValueError("Silver contains no numeric sensor features for MLlib.")
        if "event_id" not in source.columns:
            raise ValueError("Silver must contain stable event_id values.")

        features = source.select("event_id", *(
            [name for name in ("timestamp", "event_date") if name in source.columns]
        ), *numeric_columns)
        for name in numeric_columns:
            value = col(name).cast("double")
            invalid = value.isNull() | isnan(value) | (spark_abs(value) == float("inf"))
            features = features.withColumn(name, when(invalid, None).otherwise(value))
        features = features.dropDuplicates(["event_id"]).cache()
        row_count = features.count()
        if row_count < max(k + 1, 4):
            raise ValueError(f"At least {max(k + 1, 4)} unique Silver events are required; found {row_count}.")

        training, validation = features.randomSplit(
            [1.0 - validation_fraction, validation_fraction],
            seed=42,
        )
        training_count, validation_count = training.count(), validation.count()
        if training_count < k or validation_count == 0:
            raise ValueError(
                "The deterministic train/validation split is too small for the requested k; "
                f"training={training_count}, validation={validation_count}, k={k}."
            )

        imputed_columns = [f"__pm_imputed_{index}" for index in range(len(numeric_columns))]
        pipeline = Pipeline(stages=[
            Imputer(
                strategy="median",
                inputCols=numeric_columns,
                outputCols=imputed_columns,
            ),
            VectorAssembler(
                inputCols=imputed_columns,
                outputCol="raw_features",
                handleInvalid="error",
            ),
            StandardScaler(
                inputCol="raw_features",
                outputCol="features",
                withMean=True,
                withStd=True,
            ),
            KMeans(
                k=k,
                seed=42,
                maxIter=30,
                featuresCol="features",
                predictionCol="cluster",
                distanceMeasure="euclidean",
            ),
        ])
        fitted = pipeline.fit(training)
        kmeans_model = fitted.stages[-1]
        centers = [center.tolist() for center in kmeans_model.clusterCenters()]

        def distance_to_center(vector, cluster):
            if vector is None or cluster is None:
                return None
            center = centers[int(cluster)]
            values = vector.toArray()
            return float(math.sqrt(sum((float(value) - center[index]) ** 2 for index, value in enumerate(values))))

        distance = udf(distance_to_center, DoubleType())

        def with_scores(dataframe):
            predicted = fitted.transform(dataframe)
            return predicted.withColumn(
                "anomaly_score",
                distance(col("features"), col("cluster")),
            )

        training_scores = with_scores(training).cache()
        validation_scores = with_scores(validation).cache()
        threshold = training_scores.approxQuantile(
            "anomaly_score",
            [anomaly_quantile],
            0.001,
        )[0]
        if threshold is None or not math.isfinite(threshold):
            raise ValueError("MLlib could not calculate a finite anomaly score threshold.")
        training_mean = training_scores.agg(avg("anomaly_score")).first()[0]
        validation_mean = validation_scores.agg(avg("anomaly_score")).first()[0]
        validation_anomaly_count = validation_scores.filter(col("anomaly_score") > threshold).count()

        model_path = Path(model_path)
        predictions_path = Path(predictions_path)
        model_path.parent.mkdir(parents=True, exist_ok=True)
        predictions_path.parent.mkdir(parents=True, exist_ok=True)
        fitted.write().overwrite().save(str(model_path))
        metadata_path = model_path.parent / "metadata.json"
        metadata = {
            "algorithm": "Spark MLlib KMeans centroid distance",
            "trained_at": datetime.now(timezone.utc).isoformat(),
            "source": str(silver_path),
            "training_rows": training_count,
            "validation_rows": validation_count,
            "features": numeric_columns,
            "k": k,
            "seed": 42,
            "validation_fraction": validation_fraction,
            "anomaly_quantile": anomaly_quantile,
            "anomaly_score_threshold": float(threshold),
            "training_mean_distance": float(training_mean),
            "validation_mean_distance": float(validation_mean),
            "validation_anomaly_rate": validation_anomaly_count / validation_count,
            "predictions_path": str(predictions_path),
            "labels_available": False,
            "interpretation": "Distance-based anomaly indicator; not a failure probability.",
        }
        metadata_path.write_text(json.dumps(metadata, indent=2), encoding="utf-8")

        scored = with_scores(features).select(
            "event_id",
            *[name for name in ("timestamp", "event_date") if name in features.columns],
            "cluster",
            "anomaly_score",
            when(col("anomaly_score") > threshold, lit(1)).otherwise(lit(0)).alias("anomaly"),
        )
        scored.write.format("delta").mode("overwrite").save(str(predictions_path))

        mlflow.set_tracking_uri(tracking_uri)
        mlflow.set_experiment(experiment_name)
        with mlflow.start_run(run_name="spark-mllib-kmeans"):
            mlflow.log_params({
                "algorithm": "Spark MLlib KMeans centroid distance",
                "k": k,
                "seed": 42,
                "validation_fraction": validation_fraction,
                "anomaly_quantile": anomaly_quantile,
                "feature_count": len(numeric_columns),
            })
            mlflow.log_metrics({
                "source_rows": row_count,
                "training_rows": training_count,
                "validation_rows": validation_count,
                "anomaly_score_threshold": float(threshold),
                "training_mean_distance": float(training_mean),
                "validation_mean_distance": float(validation_mean),
                "validation_anomaly_rate": validation_anomaly_count / validation_count,
            })
            mlflow.set_tag("labels_available", "false")
            mlflow.log_artifacts(str(model_path), artifact_path="spark_pipeline")
            mlflow.log_artifact(str(metadata_path), artifact_path="metadata")

        return metadata
    finally:
        spark.stop()


def main() -> None:
    parser = argparse.ArgumentParser(description="Train the Spark MLlib anomaly model from Silver Delta.")
    parser.add_argument("--silver-path", type=Path, default=DEFAULT_SILVER_PATH)
    parser.add_argument("--model-path", type=Path, default=DEFAULT_MODEL_PATH)
    parser.add_argument("--predictions-path", type=Path, default=DEFAULT_PREDICTIONS_PATH)
    parser.add_argument("--k", type=int, default=int(os.getenv("SPARK_MLLIB_K", "3")))
    parser.add_argument(
        "--validation-fraction",
        type=float,
        default=float(os.getenv("SPARK_MLLIB_VALIDATION_FRACTION", "0.2")),
    )
    parser.add_argument(
        "--anomaly-quantile",
        type=float,
        default=float(os.getenv("SPARK_MLLIB_ANOMALY_QUANTILE", "0.99")),
    )
    args = parser.parse_args()
    result = train_spark_mllib(
        args.silver_path,
        args.model_path,
        args.predictions_path,
        k=args.k,
        validation_fraction=args.validation_fraction,
        anomaly_quantile=args.anomaly_quantile,
    )
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
