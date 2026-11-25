# MLflow tracking server + model registry for WikiPulse.
# Official image + the two drivers it lacks: psycopg 3 (PostgreSQL backend store; SQLAlchemy 2.1
# maps `postgresql://` to psycopg 3, not psycopg2)
# and boto3 (S3 artifact store on SeaweedFS).
# Build:  docker build -f docker/mlflow.Dockerfile -t wikipulse-mlflow:3.18.1 .
FROM ghcr.io/mlflow/mlflow:v3.18.1

RUN pip install --no-cache-dir \
        "psycopg[binary]==3.3.10" \
        "boto3==1.44.23"

EXPOSE 5000

# The command (backend store, artifact destination, allowed hosts) is set by
# docker-compose.yml / deploy/k8s/base/mlflow so the same image serves both phases.
CMD ["mlflow", "server", "--host", "0.0.0.0", "--port", "5000"]
