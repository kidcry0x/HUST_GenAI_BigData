"""Shared pytest fixtures. Unit / data / model tests need no network and no Docker."""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import Any

import pytest

ROOT = Path(__file__).resolve().parents[1]
CACHE = ROOT / ".cache"

# Keep every temporary / cache directory inside the project (.cache is git- and docker-ignored).
for _var, _sub in (
    ("TMP", "tmp"),
    ("TEMP", "tmp"),
    ("TMPDIR", "tmp"),
    ("MPLCONFIGDIR", "mpl"),
    ("PREFECT_HOME", "prefect"),
):
    (CACHE / _sub).mkdir(parents=True, exist_ok=True)
    os.environ[_var] = str(CACHE / _sub)
tempfile.tempdir = str(CACHE / "tmp")

# Must be set before wikipulse modules configure tracing / MLflow at import time.
os.environ.setdefault("WIKIPULSE_TRACING_ENABLED", "false")
os.environ.setdefault("MLFLOW_DISABLE_AGENT_HINT", "1")
os.environ.setdefault("MLFLOW_DISABLE_TELEMETRY", "true")
os.environ.setdefault("WIKIPULSE_HEARTBEAT_FILE", str(CACHE / "tmp" / "wikipulse-heartbeat"))

sys.path.insert(0, str(Path(__file__).parent))


def pytest_configure(config: pytest.Config) -> None:
    """Put pytest's ``tmp_path`` directories under ``.cache/pytest-tmp``."""
    if not config.option.basetemp:
        config.option.basetemp = str(CACHE / "pytest-tmp")


from fakes import EditFactory, FakeKafkaProducer, FakeRedis  # noqa: E402
from wikipulse.config import Settings  # noqa: E402
from wikipulse.kafka import JsonProducer  # noqa: E402

FIXTURES = Path(__file__).parent / "fixtures"


def load_jsonl(name: str) -> list[Any]:
    """Load a JSONL fixture file."""
    with (FIXTURES / name).open(encoding="utf-8") as fh:
        return [json.loads(line) for line in fh if line.strip()]


@pytest.fixture(scope="session")
def recentchange_events() -> list[dict[str, Any]]:
    """Real (anonymized) recentchange events."""
    return load_jsonl("recentchange.jsonl")


@pytest.fixture(scope="session")
def tags_events() -> list[dict[str, Any]]:
    """Real (anonymized) revision-tags-change events."""
    return load_jsonl("revision_tags_change.jsonl")


@pytest.fixture(scope="session")
def revert_risk_events() -> list[dict[str, Any]]:
    """Real (anonymized) revert-risk prediction events."""
    return load_jsonl("revert_risk.jsonl")


@pytest.fixture(scope="session")
def rc_api_rows() -> list[dict[str, Any]]:
    """Real (anonymized) MediaWiki RC API items: ``{"wiki": ..., "item": {...}}``."""
    return load_jsonl("rc_api.jsonl")


@pytest.fixture(scope="session")
def broken_events() -> list[dict[str, Any]]:
    """Hand-made invalid raw messages with the expected DLQ error type."""
    return load_jsonl("broken_events.jsonl")


@pytest.fixture
def settings(tmp_path: Path) -> Settings:
    """Settings isolated from the developer's environment."""
    return Settings(
        wikis=["enwiki", "viwiki"],
        user_hash_salt="test-salt",
        tracing_enabled=False,
        model_poll_seconds=0,
        heartbeat_file=str(tmp_path / "hb"),
        mlflow_tracking_uri=f"sqlite:///{(tmp_path / 'mlflow.db').as_posix()}",
    )


@pytest.fixture(scope="session")
def mlflow_db_template() -> Path:
    """A fully migrated MLflow SQLite database, cached in ``.cache`` per MLflow version.

    Running MLflow's Alembic migrations takes 30-60 s on Windows, so it is done once (in a
    subprocess, so no SQLite handle stays open) and copied for each test module.
    """
    import mlflow

    path = CACHE / "mlflow-template" / f"mlflow-{mlflow.__version__}.db"
    if not path.exists():
        path.parent.mkdir(parents=True, exist_ok=True)
        building = path.with_name(path.name + ".building")
        building.unlink(missing_ok=True)
        code = "import sys; from mlflow.tracking import MlflowClient; MlflowClient(sys.argv[1]).search_experiments()"
        subprocess.run(
            [sys.executable, "-c", code, f"sqlite:///{building.as_posix()}"],
            check=True,
            env=os.environ.copy(),
            capture_output=True,
        )
        building.replace(path)
    return path


@pytest.fixture(scope="module")
def mlflow_tracking_uri(mlflow_db_template: Path, tmp_path_factory: pytest.TempPathFactory) -> str:
    """A fresh, already migrated SQLite tracking URI for one test module."""
    root = tmp_path_factory.mktemp("mlflow")
    db = root / "mlflow.db"
    shutil.copyfile(mlflow_db_template, db)
    return f"sqlite:///{db.as_posix()}"


@pytest.fixture
def make_edit() -> EditFactory:
    """Factory for :class:`CleanEdit` objects."""
    return EditFactory()


@pytest.fixture
def fake_redis() -> FakeRedis:
    """In-memory Redis double."""
    return FakeRedis()


@pytest.fixture
def kafka_producer() -> FakeKafkaProducer:
    """Recording Kafka producer double."""
    return FakeKafkaProducer()


@pytest.fixture
def json_producer(kafka_producer: FakeKafkaProducer) -> JsonProducer:
    """A :class:`JsonProducer` around the recording double."""
    return JsonProducer(kafka_producer)
