"""Application settings loaded from environment variables (prefix ``WIKIPULSE_``).

See ``docs/architecture.md`` section 3 for the meaning of each variable.
"""

from __future__ import annotations

from functools import lru_cache
from typing import Annotated, Any

from pydantic import AliasChoices, Field, field_validator
from pydantic_settings import BaseSettings, NoDecode, SettingsConfigDict

DEFAULT_USER_AGENT = (
    "WikiPulse/0.1 (MLOps course project; https://github.com/kidcry0x/wikipulse_mlops)"
)
DEFAULT_LIFTWING_URL = (
    "https://api.wikimedia.org/service/lw/inference/v1/models/revertrisk-language-agnostic:predict"
)


def _alias(env_name: str, field_name: str) -> AliasChoices:
    """Accept an un-prefixed environment variable and the plain field name."""
    return AliasChoices(env_name, field_name)


class Settings(BaseSettings):
    """All runtime configuration of WikiPulse services and flows."""

    model_config = SettingsConfigDict(
        env_prefix="WIKIPULSE_",
        extra="ignore",
        populate_by_name=True,
    )

    service_name: str = ""
    wikis: Annotated[list[str], NoDecode] = Field(default_factory=lambda: ["enwiki", "viwiki"])
    user_agent: str = DEFAULT_USER_AGENT
    # Pace of MediaWiki Action API calls (bootstrap dataset). Wikimedia allows 10/min for a
    # User-Agent without contact info, 200/min with a URL or e-mail in it.
    api_requests_per_minute: float = 8.0
    kafka_bootstrap: str = "localhost:9094"
    redis_url: str = "redis://localhost:6379/0"
    postgres_dsn: str = "postgresql://wikipulse:wikipulse@localhost:5432/wikipulse"
    s3_endpoint: str = "http://localhost:18333"
    s3_bucket: str = "wikipulse"
    aws_access_key_id: str = Field(
        default="wikipulse", validation_alias=_alias("AWS_ACCESS_KEY_ID", "aws_access_key_id")
    )
    aws_secret_access_key: str = Field(
        default="wikipulse-secret",
        validation_alias=_alias("AWS_SECRET_ACCESS_KEY", "aws_secret_access_key"),
    )
    mlflow_tracking_uri: str = Field(
        default="http://localhost:5000",
        validation_alias=_alias("MLFLOW_TRACKING_URI", "mlflow_tracking_uri"),
    )
    mlflow_s3_endpoint_url: str = Field(
        default="http://localhost:18333",
        validation_alias=_alias("MLFLOW_S3_ENDPOINT_URL", "mlflow_s3_endpoint_url"),
    )
    model_name: str = "wikipulse-revert-risk"
    model_alias: str = "champion"
    model_version: str = ""
    model_path: str = ""
    model_poll_seconds: int = 60
    model_server_url: str = "http://localhost:18000"
    liftwing_url: str = DEFAULT_LIFTWING_URL
    label_window_hours: int = 48
    online_window_hours: int = 24
    backfill_since: str = ""
    ingest_wiki_prefilter: bool = True
    prefect_api_url: str = "http://localhost:4200/api"
    pushgateway_url: str = "http://localhost:9091"
    otlp_endpoint: str = "http://localhost:4318"
    tracing_enabled: bool = True
    metrics_port: int | None = None
    user_hash_salt: str = "change-me"
    log_level: str = "INFO"
    heartbeat_file: str = "/tmp/wikipulse-heartbeat"
    # Pulse Digest (optional LLM component, see docs/architecture.md section 18)
    ollama_url: str = "http://localhost:11434"
    llm_model: str = "qwen3.5:9b"
    llm_judge_model: str = "gemma4:12b"
    llm_timeout_seconds: float = 180.0
    digest_top_n: int = 5

    @field_validator("wikis", mode="before")
    @classmethod
    def _split_wikis(cls, value: Any) -> Any:
        """Allow ``WIKIPULSE_WIKIS=enwiki,viwiki`` as well as a list."""
        if isinstance(value, str):
            return [w.strip() for w in value.split(",") if w.strip()]
        return value

    @field_validator("metrics_port", mode="before")
    @classmethod
    def _empty_port(cls, value: Any) -> Any:
        """Treat an empty string as "use the service default"."""
        if value == "":
            return None
        return value

    def service(self, default_name: str) -> str:
        """Return the configured service name or ``default_name``."""
        return self.service_name or default_name

    def port(self, default_port: int) -> int:
        """Return the configured metrics port or ``default_port``."""
        return self.metrics_port if self.metrics_port is not None else default_port


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Return the process-wide settings (cached)."""
    return Settings()


def wiki_to_lang(wiki: str) -> str:
    """Map a wiki database name to a Lift Wing ``lang`` (``enwiki`` -> ``en``)."""
    return wiki[: -len("wiki")] if wiki.endswith("wiki") else wiki
