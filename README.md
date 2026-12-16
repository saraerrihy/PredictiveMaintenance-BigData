# Predictive Maintenance – Big Data Platform

A Big Data platform for industrial predictive maintenance, designed to process sensor data, monitor equipment conditions, detect anomalies, and anticipate potential failures.

## Project Objectives

- Ingest industrial sensor data using Apache Kafka.
- Build a Lakehouse architecture with Delta Lake.
- Process large-scale data using Apache Spark.
- Ensure data quality with Great Expectations.
- Develop predictive maintenance models using Spark MLlib.
- Track experiments with MLflow.
- Orchestrate pipelines using Apache Airflow.
- Visualize insights with Apache Superset and Grafana.

## Architecture

The platform follows a Kappa architecture with a Medallion data model:

- Bronze: Raw sensor data.
- Silver: Cleaned and validated data.
- Gold: Aggregated data and analytical indicators.

## Technologies

Python | Apache Kafka | Apache Spark | Delta Lake | MLlib | Airflow | MLflow | Docker | Superset | Grafana

## Dataset

MetroPT industrial sensor dataset.

## Project Status

In development.
