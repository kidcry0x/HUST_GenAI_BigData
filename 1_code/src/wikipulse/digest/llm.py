"""Minimal Ollama client: one non-streaming ``/api/chat`` call with a JSON-schema output.

Structured outputs (``format`` = JSON schema) constrain decoding, so the answer always parses;
``think: false`` skips the reasoning tokens of thinking models (Qwen3.5), and ``temperature``
0 with a fixed ``seed`` makes eval runs repeatable. ``unload`` frees the GPU right after a
batch (``keep_alive: 0``) because the GPU is shared with other work.
"""

from __future__ import annotations

import contextlib
import json
import time
from dataclasses import dataclass
from typing import Any

import httpx

DEFAULT_SEED = 42


class LLMError(Exception):
    """The LLM call failed or returned something unusable."""


@dataclass(frozen=True)
class LLMResult:
    """Parsed answer plus the usage numbers Ollama reports."""

    content: dict[str, Any]
    model: str
    prompt_tokens: int
    completion_tokens: int
    latency_seconds: float
    load_seconds: float


class OllamaClient:
    """Talks to ``{base_url}/api/*``."""

    def __init__(
        self, base_url: str, timeout: float = 180.0, client: httpx.Client | None = None
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.http = client or httpx.Client(timeout=timeout)

    def models(self) -> set[str]:
        """Names of the locally available models (``GET /api/tags``)."""
        try:
            response = self.http.get(f"{self.base_url}/api/tags")
            response.raise_for_status()
        except httpx.HTTPError as exc:
            raise LLMError(f"ollama unreachable: {exc}") from exc
        return {str(m.get("name")) for m in response.json().get("models", [])}

    def chat_json(
        self,
        model: str,
        messages: list[dict[str, str]],
        schema: dict[str, Any],
        *,
        temperature: float = 0.0,
        seed: int = DEFAULT_SEED,
        keep_alive: str | int = "1m",
        num_predict: int = 512,
    ) -> LLMResult:
        """Chat completion whose content must be a JSON object matching ``schema``."""
        payload = {
            "model": model,
            "messages": messages,
            "stream": False,
            "think": False,
            "format": schema,
            "keep_alive": keep_alive,
            "options": {"temperature": temperature, "seed": seed, "num_predict": num_predict},
        }
        started = time.perf_counter()
        try:
            response = self.http.post(f"{self.base_url}/api/chat", json=payload)
            response.raise_for_status()
            body = response.json()
        except (httpx.HTTPError, ValueError) as exc:
            raise LLMError(f"ollama chat failed: {exc}") from exc
        elapsed = time.perf_counter() - started
        raw = str(body.get("message", {}).get("content", ""))
        try:
            content = json.loads(raw)
        except json.JSONDecodeError as exc:
            raise LLMError(f"model returned invalid JSON: {raw[:200]!r}") from exc
        if not isinstance(content, dict):  # pragma: no cover - the schema requires an object
            raise LLMError("model returned a JSON value that is not an object")
        return LLMResult(
            content=content,
            model=model,
            prompt_tokens=int(body.get("prompt_eval_count") or 0),
            completion_tokens=int(body.get("eval_count") or 0),
            latency_seconds=float(body.get("total_duration") or 0) / 1e9 or elapsed,
            load_seconds=float(body.get("load_duration") or 0) / 1e9,
        )

    def unload(self, model: str) -> None:
        """Drop ``model`` from VRAM now (best effort)."""
        with contextlib.suppress(httpx.HTTPError):
            self.http.post(
                f"{self.base_url}/api/chat",
                json={"model": model, "messages": [], "keep_alive": 0},
            )
