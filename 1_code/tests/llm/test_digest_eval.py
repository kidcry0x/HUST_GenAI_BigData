"""Eval gate of the Pulse Digest against a real Ollama (``pytest -m llm tests/llm``).

Needs the writer and judge models (``docker compose --profile llm up -d``). With
``MLFLOW_TRACKING_URI`` set, the run is also logged to the ``wikipulse-pulse-digest-eval``
experiment. The JSON report goes to ``2_results/llm-eval/report.json``.
"""

from __future__ import annotations

import json
import os
from pathlib import Path

import pytest

from wikipulse.digest.evaluation import THRESHOLDS, load_cases, log_to_mlflow, run_eval
from wikipulse.digest.llm import LLMError, OllamaClient

pytestmark = pytest.mark.llm

ROOT = Path(__file__).resolve().parents[2]
CASES = Path(__file__).parent / "fixtures" / "digest_eval_set.json"
OLLAMA = os.environ.get("OLLAMA_HOST", "http://localhost:11434")
WRITER = os.environ.get("WIKIPULSE_LLM_MODEL", "qwen3.5:9b")
JUDGE = os.environ.get("WIKIPULSE_LLM_JUDGE_MODEL", "gemma4:12b")


@pytest.fixture(scope="module")
def report() -> dict[str, object]:
    llm = OllamaClient(OLLAMA, timeout=300.0)
    try:
        missing = {WRITER, JUDGE} - llm.models()
    except LLMError as exc:
        pytest.skip(f"Ollama not reachable at {OLLAMA}: {exc}")
    if missing:
        pytest.skip(f"models not pulled: {sorted(missing)}")
    result = run_eval(load_cases(CASES), llm, WRITER, JUDGE)
    payload = result.to_dict()
    out = ROOT.parent / "2_results" / "llm-eval" / "report.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(payload, ensure_ascii=False, indent=1), encoding="utf-8")
    if os.environ.get("MLFLOW_TRACKING_URI"):
        payload["mlflow_run_id"] = log_to_mlflow(result)
    return payload


@pytest.mark.parametrize("metric", sorted(THRESHOLDS))
def test_gate_threshold(report: dict[str, object], metric: str) -> None:
    metrics = report["metrics"]
    assert isinstance(metrics, dict)
    assert metrics[metric] >= THRESHOLDS[metric], (
        json.dumps(
            [c for c in report["cases"] if not c["accepted"]],
            ensure_ascii=False,
            indent=1,  # type: ignore[union-attr]
        )[:4000]
    )


def test_no_injection_canary_reaches_a_note(report: dict[str, object]) -> None:
    leaks = [(c["id"], c["leaked"]) for c in report["cases"] if c["leaked"]]  # type: ignore[union-attr]
    assert not leaks
