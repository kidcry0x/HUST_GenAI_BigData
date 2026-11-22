from __future__ import annotations

import math
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import httpx
import numpy as np
import pytest

from wikipulse.training import evaluate, rc_api
from wikipulse.training.gate import decide

NOW = datetime(2026, 12, 13, 12, tzinfo=UTC)


# --------------------------------------------------------------------------- evaluate


def test_basic_metrics() -> None:
    y = np.array([1, 0, 1, 0, 0, 0, 0, 0, 0, 1])
    s = np.array([0.9, 0.8, 0.7, 0.3, 0.2, 0.2, 0.1, 0.1, 0.05, 0.6])
    m = evaluate.classification_metrics(y, s)
    assert 0 < m["pr_auc"] <= 1 and 0 < m["roc_auc"] <= 1
    assert m["precision_at_100"] == pytest.approx(0.3)
    assert m["precision_at_1pct"] == 1.0
    assert 0 <= m["recall_at_fpr_1pct"] <= 1
    assert m["brier"] > 0
    assert evaluate.precision_at_k(y, s, 2) == 0.5


def test_single_class_gives_nan() -> None:
    assert math.isnan(evaluate.pr_auc([0, 0], [0.1, 0.2]))
    assert math.isnan(evaluate.roc_auc([1, 1], [0.1, 0.2]))
    assert math.isnan(evaluate.recall_at_fpr([0], [0.1]))
    assert evaluate.best_f1_threshold([0, 0], [0.1, 0.2]) == 0.5
    assert math.isnan(evaluate.precision_at_k([], [], 10))
    assert math.isnan(evaluate.brier([], []))


def test_best_f1_threshold_separates_classes() -> None:
    y = np.array([0, 0, 0, 1, 1])
    s = np.array([0.1, 0.2, 0.3, 0.8, 0.9])
    assert evaluate.best_f1_threshold(y, s) == pytest.approx(0.8)


def test_slice_metric_names_are_mlflow_safe() -> None:
    import pandas as pd
    from mlflow.utils.validation import _validate_metric_name

    frame = pd.DataFrame(
        {
            "wiki": ["enwiki", "enwiki", "viwiki", "viwiki"],
            "user_kind": ["anonymous"] * 4,
            "y": [1, 0, 1, 0],
            "score": [0.9, 0.1, 0.8, 0.3],
        }
    )
    metrics = evaluate.slice_metrics(frame)
    assert set(metrics) == {
        "pr_auc__wiki_enwiki",
        "pr_auc__wiki_viwiki",
        "pr_auc__user_kind_anonymous",
    }
    for name in metrics:
        _validate_metric_name(name)


def test_latency_size_and_plot(tmp_path: Path) -> None:
    import pandas as pd

    from wikipulse.features import FEATURE_COLUMNS

    frame = pd.DataFrame(np.zeros((10, len(FEATURE_COLUMNS))), columns=FEATURE_COLUMNS)
    latency = evaluate.latency_p95_ms_per_row(lambda f: np.zeros(len(f)), frame)
    assert latency >= 0
    assert evaluate.model_size_kb({"a": 1}) > 0
    out = evaluate.plot_pr_curve([0, 1, 0, 1], [0.1, 0.9, 0.2, 0.7], tmp_path / "pr.png")
    assert out.exists() and out.stat().st_size > 0


# --------------------------------------------------------------------------- gate


def test_gate_against_champion() -> None:
    ok = decide(0.42, 1.0, True, baseline_pr_auc=0.3, champion_pr_auc=0.40)
    assert ok.passed and ok.reference == "champion"
    worse = decide(0.39, 1.0, True, baseline_pr_auc=0.3, champion_pr_auc=0.40)
    assert not worse.passed and "champion" in worse.reasons[0]
    delta = decide(0.41, 1.0, True, baseline_pr_auc=0.3, champion_pr_auc=0.40, min_delta=0.02)
    assert not delta.passed


def test_gate_without_champion_must_beat_baseline() -> None:
    assert decide(0.31, 1.0, True, baseline_pr_auc=0.3).passed
    tie = decide(0.30, 1.0, True, baseline_pr_auc=0.3)
    assert not tie.passed and tie.reference == "baseline"


def test_gate_latency_behavioral_nan() -> None:
    slow = decide(0.9, 5.0, True, baseline_pr_auc=0.1)
    assert not slow.passed and "latency" in slow.reasons[0]
    assert not decide(0.9, 1.0, False, baseline_pr_auc=0.1).passed
    nan = decide(float("nan"), 1.0, True, baseline_pr_auc=0.1)
    assert not nan.passed
    assert decide(0.9, 1.0, True, 0.1, champion_pr_auc=float("nan")).reference == "baseline"
    # Miscalibrated scores: Brier no better than predicting the 5.6 % base rate everywhere.
    inflated = decide(0.9, 1.0, True, 0.1, brier=0.1295, base_rate=0.056)
    assert not inflated.passed and "miscalibrated" in inflated.reasons[0]
    assert decide(0.9, 1.0, True, 0.1, brier=0.0465, base_rate=0.056).passed
    assert "reasons" in slow.to_dict()


# --------------------------------------------------------------------------- RC API fetcher


def api_page(items: list[dict[str, Any]], cont: str | None) -> dict[str, Any]:
    page: dict[str, Any] = {"batchcomplete": True, "query": {"recentchanges": items}}
    if cont:
        page["continue"] = {"rccontinue": cont, "continue": "-||"}
    return page


def test_fetcher_is_polite_and_follows_continuation(rc_api_rows: list[dict[str, Any]]) -> None:
    items = [r["item"] for r in rc_api_rows if r["wiki"] == "enwiki"]
    pages = [
        api_page(items[:5], "c1"),
        {"error": {"code": "maxlag", "info": "lagged"}},
        api_page(items[5:10], "c2"),
        api_page(items[10:], None),
    ]
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        body = pages[len(requests) - 1]
        headers = {"Retry-After": "3"} if "error" in body else {}
        return httpx.Response(200, json=body, headers=headers)

    sleeps: list[float] = []
    cfg = rc_api.FetchConfig(wiki="enwiki", days=7, max_rows=10_000, requests_per_minute=240)
    edits, labels = rc_api.fetch_edits(
        cfg,
        "WikiPulse-test",
        "salt",
        client=httpx.Client(transport=httpx.MockTransport(handler)),
        sleep=sleeps.append,
        now=NOW,
    )
    assert len(edits) == len(items)
    assert sum(labels.values()) == sum("mw-reverted" in i.get("tags", []) for i in items)
    first = requests[0].url.params
    assert requests[0].url.host == "en.wikipedia.org"
    assert requests[0].headers["user-agent"] == "WikiPulse-test"
    assert first["maxlag"] == "5" and first["formatversion"] == "2" and first["rclimit"] == "500"
    assert (
        first["rcstart"] == "2026-12-11T12:00:00Z"
    )  # newest edit is older than the 48 h label window
    assert first["rcend"] == "2026-12-04T12:00:00Z"
    assert first["rcshow"] == "!bot" and first["rcnamespace"] == "0"
    assert requests[2].url.params["rccontinue"] == "c1"
    assert requests[3].url.params["rccontinue"] == "c2"
    assert sleeps == [0.25, 3.0, 0.25]


def test_fetcher_respects_max_rows(rc_api_rows: list[dict[str, Any]]) -> None:
    items = [r["item"] for r in rc_api_rows]
    client = httpx.Client(
        transport=httpx.MockTransport(lambda r: httpx.Response(200, json=api_page(items, "more")))
    )
    cfg = rc_api.FetchConfig(wiki="viwiki", max_rows=7)
    assert (
        len(list(rc_api.iter_rc_items(cfg, "UA", client=client, sleep=lambda s: None, now=NOW)))
        == 7
    )
    assert rc_api.api_url("viwiki") == "https://vi.wikipedia.org/w/api.php"


def test_fetcher_raises_on_api_error() -> None:
    client = httpx.Client(
        transport=httpx.MockTransport(
            lambda r: httpx.Response(200, json={"error": {"code": "badparam"}})
        )
    )
    with pytest.raises(RuntimeError):
        list(
            rc_api.iter_rc_items(
                rc_api.FetchConfig(wiki="enwiki"), "UA", client=client, sleep=lambda s: None
            )
        )


def test_fetcher_backs_off_on_429_and_paces_requests(rc_api_rows: list[dict[str, Any]]) -> None:
    """Wikimedia rate limits: wait Retry-After on 429, back off without it, never hammer."""
    items = [r["item"] for r in rc_api_rows if r["wiki"] == "enwiki"]
    answers = [
        httpx.Response(429, headers={"Retry-After": "42"}),
        httpx.Response(503),
        httpx.Response(200, json=api_page(items[:3], "c1")),
        httpx.Response(200, json=api_page(items[3:6], None)),
    ]
    calls: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(request)
        return answers[len(calls) - 1]

    sleeps: list[float] = []
    cfg = rc_api.FetchConfig(wiki="enwiki", max_rows=10_000)  # default 8 requests/minute
    got = list(
        rc_api.iter_rc_items(
            cfg,
            "UA",
            client=httpx.Client(transport=httpx.MockTransport(handler)),
            sleep=sleeps.append,
            now=NOW,
        )
    )
    assert len(got) == 6 and len(calls) == 4
    assert sleeps == [42.0, 10.0, 7.5]  # Retry-After, then 5 s x 2^1, then the 8/min pace
    assert 60 / cfg.pause_seconds <= 10  # stays under the "unidentified" 10 requests/minute


def test_fetcher_gives_up_after_repeated_throttling() -> None:
    client = httpx.Client(transport=httpx.MockTransport(lambda r: httpx.Response(429)))
    with pytest.raises(httpx.HTTPStatusError):
        list(
            rc_api.iter_rc_items(
                rc_api.FetchConfig(wiki="enwiki"), "UA", client=client, sleep=lambda s: None
            )
        )
