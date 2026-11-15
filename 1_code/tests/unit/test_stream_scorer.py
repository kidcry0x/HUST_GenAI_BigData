from __future__ import annotations

import json
from typing import Any

import httpx
import pytest
from opentelemetry.sdk.trace import TracerProvider

from fakes import EditFactory, FakeRedis, message
from wikipulse.features import FEATURE_COLUMNS, RedisWindowStore
from wikipulse.schemas import Prediction
from wikipulse.services import stream_scorer as ss

TRACER = TracerProvider().get_tracer("test")
MODEL_URL = "http://model-server:8000"
LW_URL = "https://liftwing.test/predict"


class Clock:
    def __init__(self) -> None:
        self.now = 0.0

    def __call__(self) -> float:
        return self.now


def model_ok(request: httpx.Request) -> httpx.Response:
    body = json.loads(request.content)
    assert set(body["features"]) == set(FEATURE_COLUMNS)
    return httpx.Response(
        200,
        json={
            "score": 0.9,
            "label": True,
            "threshold": 0.4,
            "model_name": "wikipulse-revert-risk",
            "model_version": "7",
            "feature_set_version": "v1",
        },
    )


def liftwing_ok(request: httpx.Request) -> httpx.Response:
    body = json.loads(request.content)
    assert body["lang"] in ("en", "vi")
    assert request.headers["user-agent"] == "UA"
    return httpx.Response(
        200,
        json={
            "model_name": "revertrisk-language-agnostic",
            "model_version": "3",
            "output": {"prediction": False, "probabilities": {"true": 0.2, "false": 0.8}},
        },
    )


def routed(model: Any, liftwing: Any) -> httpx.Client:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.host == "model-server":
            return model(request)
        return liftwing(request)

    return httpx.Client(transport=httpx.MockTransport(handler))


def chain_for(client: httpx.Client, breaker: ss.CircuitBreaker | None = None) -> ss.FallbackChain:
    breaker = breaker or ss.CircuitBreaker()
    return ss.FallbackChain(
        ss.ModelServerScorer(MODEL_URL, client, breaker),
        ss.LiftWingScorer(LW_URL, "UA", client),
    )


def features() -> dict[str, float]:
    return dict.fromkeys(FEATURE_COLUMNS, 0.0)


def test_circuit_breaker_opens_and_half_opens() -> None:
    clock = Clock()
    breaker = ss.CircuitBreaker(failure_threshold=5, reset_timeout=30, clock=clock)
    for _ in range(4):
        breaker.record_failure()
    assert breaker.allow()
    breaker.record_failure()
    assert breaker.is_open and not breaker.allow()
    clock.now = 29.9
    assert not breaker.allow()
    clock.now = 30.0
    assert breaker.allow()  # half-open trial
    breaker.record_failure()  # trial failed -> open again
    assert not breaker.allow()
    clock.now = 61
    breaker.record_success()
    assert breaker.allow() and breaker.failures == 0


def test_model_server_is_used_when_healthy(make_edit: EditFactory) -> None:
    outcome = chain_for(routed(model_ok, liftwing_ok)).score(make_edit(), features())
    assert outcome.source == "model" and outcome.model_version == "7" and outcome.label


def test_fallback_to_liftwing_then_rules(make_edit: EditFactory) -> None:
    def broken(request: httpx.Request) -> httpx.Response:
        return httpx.Response(500)

    def timeout(request: httpx.Request) -> httpx.Response:
        raise httpx.ReadTimeout("slow", request=request)

    lw = chain_for(routed(broken, liftwing_ok)).score(make_edit(wiki="viwiki"), features())
    assert lw.source == "liftwing" and lw.score == 0.2 and lw.label is False
    rules = chain_for(routed(timeout, broken)).score(make_edit(), features())
    assert rules.source == "rules" and rules.model_name == "m0-rules"


def test_breaker_skips_model_server_after_failures(make_edit: EditFactory) -> None:
    calls = {"model": 0}

    def broken(request: httpx.Request) -> httpx.Response:
        calls["model"] += 1
        raise httpx.ConnectError("down", request=request)

    breaker = ss.CircuitBreaker(failure_threshold=5, reset_timeout=30, clock=Clock())
    chain = chain_for(routed(broken, liftwing_ok), breaker)
    for _ in range(8):
        assert chain.score(make_edit(), features()).source == "liftwing"
    assert calls["model"] == 5
    assert breaker.is_open


def test_liftwing_bad_payload_falls_back(make_edit: EditFactory) -> None:
    def weird(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"unexpected": True})

    chain = ss.FallbackChain(None, ss.LiftWingScorer(LW_URL, "UA", routed(weird, weird)))
    assert chain.score(make_edit(), features()).source == "rules"


def test_stream_scorer_writes_predictions(make_edit: EditFactory, fake_redis: FakeRedis) -> None:
    written: list[Prediction] = []

    def writer(conn: Any, preds: list[Prediction]) -> int:
        written.extend(preds)
        return len(preds)

    scorer = ss.StreamScorer(
        RedisWindowStore(fake_redis),
        chain_for(routed(model_ok, liftwing_ok)),
        TRACER,
        writer=writer,
    )
    traceparent = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"
    msgs = [
        message(make_edit(user="A", page="P"), headers=[("traceparent", traceparent.encode())]),
        message(make_edit(user="A", page="P", minutes=1)),
        message(b"{not json"),
    ]
    before = ss.INGEST_TO_SCORE.collect()[0].samples
    count = next(s.value for s in before if s.name.endswith("_count"))
    result = scorer.handle_batch(msgs)
    assert len(result) == len(written) == 2
    after = ss.INGEST_TO_SCORE.collect()[0].samples
    assert next(s.value for s in after if s.name.endswith("_count")) == count + 2
    first, second = written
    assert first.source == "model" and first.features["user_edits_1h"] == 0
    assert second.features["user_edits_1h"] == 1
    assert first.trace_id == "0af7651916cd43dd8448eb211c80319c"
    assert second.trace_id is None or len(second.trace_id) == 32
    assert first.latency_ms is not None and first.latency_ms >= 0
    assert first.feature_set_version == "v1"


def test_build_chain_uses_settings(settings: Any) -> None:
    chain = ss.build_chain(
        settings, httpx.Client(transport=httpx.MockTransport(lambda r: httpx.Response(500)))
    )
    assert chain.model is not None and chain.model.url.endswith("/score")
    assert chain.liftwing is not None and "revertrisk" in chain.liftwing.url


@pytest.mark.parametrize("status", [404, 422, 503])
def test_model_error_statuses_count_as_failures(make_edit: EditFactory, status: int) -> None:
    breaker = ss.CircuitBreaker(failure_threshold=1, clock=Clock())
    client = routed(lambda r: httpx.Response(status), liftwing_ok)
    scorer = ss.ModelServerScorer(MODEL_URL, client, breaker)
    with pytest.raises(ss.ScoringUnavailableError) as err:
        scorer.score(make_edit(), features())
    assert err.value.reason == "model_error" and breaker.is_open


def test_build_chain_uses_the_model_client_for_model_server(settings: Any) -> None:
    shared = httpx.Client(transport=httpx.MockTransport(lambda r: httpx.Response(500)))
    model_client = httpx.Client(transport=httpx.MockTransport(lambda r: httpx.Response(500)))
    chain = ss.build_chain(settings, shared, model_client)
    assert chain.model is not None and chain.model.client is model_client
    assert chain.liftwing is not None and chain.liftwing.client is shared


def _client_ports(client: httpx.Client, requests: int) -> list[int]:
    """Source port of every request to a local HTTP/1.1 keep-alive server."""
    import threading
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

    ports: list[int] = []

    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"  # keep-alive capable

        def do_GET(self) -> None:  # noqa: N802 - http.server API
            ports.append(self.client_address[1])
            self.send_response(200)
            self.send_header("Content-Length", "0")
            self.end_headers()

        def log_message(self, *args: Any) -> None:
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        for _ in range(requests):
            client.get(f"http://127.0.0.1:{server.server_port}/")
    finally:
        server.shutdown()
        client.close()
    return ports


def test_model_server_client_opens_a_connection_per_request() -> None:
    # kube-proxy balances connections: one connection per request is what lets a canary pod
    # (or a pod added by autoscaling) receive its share of the scoring traffic.
    assert len(set(_client_ports(ss.model_server_client(), 4))) == 4
    assert len(set(_client_ports(httpx.Client(), 4))) == 1  # the default pins one connection
