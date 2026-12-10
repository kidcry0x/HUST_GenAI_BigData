from __future__ import annotations

import pytest

from wikipulse.config import Settings, wiki_to_lang


def test_defaults_follow_spec(monkeypatch: pytest.MonkeyPatch) -> None:
    for var in (
        "WIKIPULSE_WIKIS",
        "MLFLOW_TRACKING_URI",
        "AWS_ACCESS_KEY_ID",
        "WIKIPULSE_METRICS_PORT",
    ):
        monkeypatch.delenv(var, raising=False)
    s = Settings()
    assert s.wikis == ["enwiki", "viwiki"]
    assert s.kafka_bootstrap == "localhost:9094"
    assert s.model_name == "wikipulse-revert-risk"
    assert s.model_alias == "champion"
    assert s.model_poll_seconds == 60
    assert s.label_window_hours == 48
    assert s.mlflow_tracking_uri == "http://localhost:5000"
    assert s.aws_access_key_id == "wikipulse"
    assert "WikiPulse/0.1" in s.user_agent


def test_env_parsing(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("WIKIPULSE_WIKIS", "enwiki, viwiki ,dewiki")
    monkeypatch.setenv("MLFLOW_TRACKING_URI", "http://mlflow:5000")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "s3cr3t")
    monkeypatch.setenv("WIKIPULSE_METRICS_PORT", "9999")
    monkeypatch.setenv("WIKIPULSE_TRACING_ENABLED", "false")
    s = Settings()
    assert s.wikis == ["enwiki", "viwiki", "dewiki"]
    assert s.mlflow_tracking_uri == "http://mlflow:5000"
    assert s.aws_secret_access_key == "s3cr3t"
    assert s.port(9101) == 9999
    assert s.tracing_enabled is False


def test_service_name_and_port_defaults(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("WIKIPULSE_METRICS_PORT", "")
    monkeypatch.delenv("WIKIPULSE_SERVICE_NAME", raising=False)
    s = Settings()
    assert s.port(9105) == 9105
    assert s.service("stream-scorer") == "stream-scorer"
    assert Settings(service_name="x").service("y") == "x"


@pytest.mark.parametrize(
    ("wiki", "lang"), [("enwiki", "en"), ("viwiki", "vi"), ("simplewiki", "simple"), ("x", "x")]
)
def test_wiki_to_lang(wiki: str, lang: str) -> None:
    assert wiki_to_lang(wiki) == lang
