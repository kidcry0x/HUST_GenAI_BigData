"""Promotion gate: challenger -> champion (spec section 9).

On the same (latest) validation split:
``pr_auc(challenger) >= pr_auc(champion) + min_delta``, ``latency_p95_ms_per_row < 5``
all behavioral tests pass, and the Brier score beats a constant predictor at the
base rate (catches miscalibrated scores). Without a champion the challenger must
beat the LogReg baseline.
"""

from __future__ import annotations

import math
from dataclasses import asdict, dataclass, field
from typing import Any

MAX_LATENCY_MS = 5.0


@dataclass
class GateDecision:
    """Result of the promotion gate."""

    passed: bool
    reference: str
    challenger_pr_auc: float
    reference_pr_auc: float | None
    reasons: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        """JSON-able representation."""
        return asdict(self)


def decide(
    challenger_pr_auc: float,
    latency_p95_ms: float,
    behavioral_passed: bool,
    baseline_pr_auc: float,
    champion_pr_auc: float | None = None,
    min_delta: float = 0.0,
    max_latency_ms: float = MAX_LATENCY_MS,
    brier: float | None = None,
    base_rate: float | None = None,
) -> GateDecision:
    """Return whether the challenger may become champion, with human-readable reasons."""
    reasons: list[str] = []
    if math.isnan(challenger_pr_auc):
        reasons.append("challenger pr_auc is NaN (validation split has a single class)")
    if champion_pr_auc is not None and not math.isnan(champion_pr_auc):
        reference, ref_value = "champion", champion_pr_auc
        if not challenger_pr_auc >= champion_pr_auc + min_delta:
            reasons.append(
                f"pr_auc {challenger_pr_auc:.4f} < champion {champion_pr_auc:.4f} + {min_delta}"
            )
    else:
        reference, ref_value = "baseline", baseline_pr_auc
        if not challenger_pr_auc > baseline_pr_auc:
            reasons.append(
                f"pr_auc {challenger_pr_auc:.4f} does not beat baseline {baseline_pr_auc:.4f}"
            )
    if not latency_p95_ms < max_latency_ms:
        reasons.append(f"latency_p95_ms_per_row {latency_p95_ms:.3f} >= {max_latency_ms}")
    if not behavioral_passed:
        reasons.append("behavioral tests failed")
    if brier is not None and base_rate is not None and 0.0 < base_rate < 1.0:
        constant = base_rate * (1.0 - base_rate)
        if not brier < constant:
            reasons.append(
                f"brier {brier:.4f} not better than a constant predictor ({constant:.4f}): "
                "scores are miscalibrated"
            )
    return GateDecision(
        passed=not reasons,
        reference=reference,
        challenger_pr_auc=challenger_pr_auc,
        reference_pr_auc=ref_value,
        reasons=reasons,
    )
