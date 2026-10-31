"""OpenTelemetry tracing setup and W3C ``traceparent`` propagation over Kafka headers."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from typing import Any

from opentelemetry import context as otel_context
from opentelemetry import propagate, trace
from opentelemetry.trace import Tracer

KafkaHeaders = list[tuple[str, bytes]]

_configured = False


def setup_tracing(service: str, otlp_endpoint: str, enabled: bool = True) -> Tracer:
    """Install an OTLP/HTTP tracer provider (once) and return a tracer for ``service``.

    When ``enabled`` is false the global no-op provider is kept; trace context is
    still propagated, so ``trace_id`` values remain consistent across services.
    """
    global _configured
    if enabled and not _configured:
        from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
        from opentelemetry.sdk.resources import Resource
        from opentelemetry.sdk.trace import TracerProvider
        from opentelemetry.sdk.trace.export import BatchSpanProcessor

        provider = TracerProvider(resource=Resource.create({"service.name": service}))
        exporter = OTLPSpanExporter(endpoint=otlp_endpoint.rstrip("/") + "/v1/traces")
        provider.add_span_processor(BatchSpanProcessor(exporter))
        trace.set_tracer_provider(provider)
        _configured = True
    return trace.get_tracer(f"wikipulse.{service}")


def get_tracer(name: str = "wikipulse") -> Tracer:
    """Return a tracer from the current global provider."""
    return trace.get_tracer(name)


def inject_headers(extra: Mapping[str, str] | None = None) -> KafkaHeaders:
    """Return Kafka headers carrying the current trace context (``traceparent``)."""
    carrier: dict[str, str] = {}
    propagate.inject(carrier)
    if extra:
        carrier.update(extra)
    return [(key, value.encode("utf-8")) for key, value in carrier.items()]


def headers_to_dict(headers: Iterable[tuple[str, Any]] | None) -> dict[str, str]:
    """Convert confluent-kafka message headers into a ``str -> str`` mapping."""
    result: dict[str, str] = {}
    for key, value in headers or []:
        if value is None:
            continue
        result[key] = value.decode("utf-8", "replace") if isinstance(value, bytes) else str(value)
    return result


def extract_context(headers: Iterable[tuple[str, Any]] | None) -> otel_context.Context:
    """Extract the remote trace context from Kafka headers."""
    return propagate.extract(headers_to_dict(headers))


def current_trace_id() -> str | None:
    """Return the active trace id as 32 hex chars, or ``None`` when there is none."""
    ctx = trace.get_current_span().get_span_context()
    return format(ctx.trace_id, "032x") if ctx.is_valid else None


def trace_id_from_traceparent(traceparent: str | None) -> str | None:
    """Parse the trace id out of a W3C ``traceparent`` header value."""
    if not traceparent:
        return None
    parts = traceparent.split("-")
    if len(parts) >= 4 and len(parts[1]) == 32:
        return parts[1]
    return None
