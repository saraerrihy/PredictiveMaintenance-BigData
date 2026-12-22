FROM ghcr.io/mlflow/mlflow:v2.19.0

RUN mkdir -p /mlflow/artifacts \
    && chown -R 50000:0 /mlflow

USER 50000:0
EXPOSE 5000
