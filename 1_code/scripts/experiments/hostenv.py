"""Environment for experiment scripts that run on the host against the Compose stack.

Reads ``.env`` (secrets, salt, User-Agent, rate) and points every client at the ports Docker
Compose publishes on localhost. Import it before anything from ``wikipulse``::

    from hostenv import load_host_env
    load_host_env()
"""

from __future__ import annotations

import os
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]  # 1_code/
RESULTS = ROOT.parent / "2_results" / "experiments"


def _read_dotenv(path: Path) -> dict[str, str]:
    values: dict[str, str] = {}
    if not path.exists():
        return values
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        values[key.strip()] = value.strip().strip('"').strip("'")
    return values


def load_host_env() -> dict[str, str]:
    """Set host-side connection settings (existing environment variables win)."""
    env = _read_dotenv(ROOT / ".env")
    pg_port = env.get("POSTGRES_HOST_PORT", "5432")
    mlflow_port = env.get("MLFLOW_HOST_PORT", "5000")
    s3_port = env.get("S3_HOST_PORT", "18333")
    defaults = {
        "WIKIPULSE_USER_AGENT": env.get("WIKIPULSE_USER_AGENT", ""),
        "WIKIPULSE_API_REQUESTS_PER_MINUTE": env.get("WIKIPULSE_API_REQUESTS_PER_MINUTE", "8"),
        "WIKIPULSE_USER_HASH_SALT": env.get("WIKIPULSE_USER_HASH_SALT", "change-me"),
        "WIKIPULSE_WIKIS": env.get("WIKIPULSE_WIKIS", '["enwiki","viwiki"]'),
        "WIKIPULSE_POSTGRES_DSN": (
            f"postgresql://wikipulse:{env.get('WIKIPULSE_DB_PASSWORD', 'wikipulse')}"
            f"@localhost:{pg_port}/wikipulse"
        ),
        "WIKIPULSE_S3_ENDPOINT": f"http://localhost:{s3_port}",
        "AWS_ACCESS_KEY_ID": env.get("AWS_ACCESS_KEY_ID", "wikipulse"),
        "AWS_SECRET_ACCESS_KEY": env.get("AWS_SECRET_ACCESS_KEY", "wikipulse-secret"),
        "AWS_DEFAULT_REGION": env.get("AWS_DEFAULT_REGION", "us-east-1"),
        "MLFLOW_TRACKING_URI": f"http://localhost:{mlflow_port}",
        "MLFLOW_S3_ENDPOINT_URL": f"http://localhost:{s3_port}",
        "PREFECT_API_URL": "http://localhost:4200/api",
        "WIKIPULSE_PUSHGATEWAY_URL": "http://localhost:9091",
        "WIKIPULSE_MODEL_SERVER_URL": "http://localhost:18000",
        "WIKIPULSE_TRACING_ENABLED": "false",
        "MLFLOW_DISABLE_TELEMETRY": "true",
    }
    for key, value in defaults.items():
        if value and key not in os.environ:
            os.environ[key] = value
    RESULTS.mkdir(parents=True, exist_ok=True)
    return env
