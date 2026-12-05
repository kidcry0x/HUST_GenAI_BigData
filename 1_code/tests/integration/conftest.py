"""Testcontainers fixtures (Kafka, PostgreSQL, Redis). Run with ``pytest -m integration``.

Containers are started lazily, once per session, only for the tests that use them. When no
Docker daemon is reachable the tests are skipped instead of erroring.
"""

from __future__ import annotations

from collections.abc import Iterator
from typing import Any

import pytest

# Same major versions as docker-compose.yml. Kafka: Testcontainers' KafkaContainer needs a
# Confluent image (KRaft mode); the Compose stack runs apache/kafka with the same protocol.
KAFKA_IMAGE = "confluentinc/cp-kafka:7.6.0"
POSTGRES_IMAGE = "postgres:18-alpine"
REDIS_IMAGE = "redis:8-alpine"


@pytest.fixture(scope="session")
def docker_available() -> None:
    """Skip integration tests when Docker is not running."""
    try:
        import docker

        docker.from_env().ping()
    except Exception as exc:  # pragma: no cover - depends on the machine
        pytest.skip(f"Docker is not available: {exc}")


@pytest.fixture(scope="session")
def kafka_bootstrap(docker_available: None) -> Iterator[str]:
    """Bootstrap address of a single-node KRaft Kafka broker."""
    from testcontainers.community.kafka import KafkaContainer

    with KafkaContainer(KAFKA_IMAGE).with_kraft() as kafka:
        yield kafka.get_bootstrap_server()


@pytest.fixture(scope="session")
def postgres_dsn(docker_available: None) -> Iterator[str]:
    """libpq DSN of a throw-away PostgreSQL database."""
    from testcontainers.community.postgres import PostgresContainer

    with PostgresContainer(
        POSTGRES_IMAGE, username="wikipulse", password="wikipulse", dbname="wikipulse", driver=None
    ) as pg:
        yield pg.get_connection_url()


@pytest.fixture
def pg_conn(postgres_dsn: str) -> Iterator[Any]:
    """Autocommit connection with a freshly created (empty) schema."""
    from wikipulse.storage import postgres

    conn = postgres.connect(postgres_dsn)
    with conn.cursor() as cur:
        cur.execute("DROP TABLE IF EXISTS predictions, labels, benchmark_scores")
    postgres.init_schema(conn)
    try:
        yield conn
    finally:
        conn.close()


@pytest.fixture(scope="session")
def redis_container(docker_available: None) -> Iterator[Any]:
    """A Redis server."""
    from testcontainers.community.redis import RedisContainer

    with RedisContainer(REDIS_IMAGE) as container:
        yield container


@pytest.fixture
def redis_client(redis_container: Any) -> Iterator[Any]:
    """A client on an empty database."""
    client = redis_container.get_client()
    client.flushdb()
    yield client
    client.close()
