# WikiPulse application image: every Python service and the Prefect flows.
# Services differ only by command (see docker-compose.yml and docs/architecture.md section 1).
# Build:  docker build -f docker/Dockerfile -t wikipulse-app:dev .
FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    PYTHONPATH=/app \
    MLFLOW_DISABLE_AGENT_HINT=1 \
    WIKIPULSE_HEARTBEAT_FILE=/tmp/wikipulse-heartbeat

# libgomp1: OpenMP runtime required by LightGBM; git: lets the train flow record git_sha when mounted.
RUN apt-get update \
    && apt-get install -y --no-install-recommends libgomp1 git \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

# Dependencies first (better layer caching), then the package itself.
COPY pyproject.toml README.md requirements.lock ./
COPY src ./src
RUN pip install --upgrade pip && pip install -c requirements.lock .

# Prefect flows are imported as the `pipelines` package (PYTHONPATH=/app).
COPY pipelines ./pipelines

ARG GIT_SHA=unknown
ENV GIT_SHA=${GIT_SHA}

RUN useradd --create-home --uid 10001 --shell /usr/sbin/nologin wikipulse \
    && chown -R wikipulse:wikipulse /app
USER wikipulse

EXPOSE 8000 8090 9101 9102 9103 9104 9105 9106 9107

# Default command is a no-op health check; docker-compose / Kubernetes set the real command.
CMD ["python", "-m", "wikipulse.health", "check", "--max-age", "60"]
