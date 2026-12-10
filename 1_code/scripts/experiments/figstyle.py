"""Shared matplotlib style for the report figures (printed A4, Vietnamese labels).

Categorical slots in fixed order (validated: CVD and normal-vision separation pass on white;
contrast below 3:1 for slots 2-4, so every series also gets a line style and a legend, and the
numbers are in the report's tables).
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

SERIES = ["#257de0", "#f47230", "#00b894", "#f2a600", "#ee7fac", "#008a17"]
LINESTYLES = ["-", "--", "-.", ":", (0, (5, 1, 1, 1)), (0, (1, 1))]
TEXT = "#191919"
TEXT_2 = "#666666"
GRID = "#e5e5e5"
REPORT_FIGURES = Path(__file__).resolve().parents[3] / "3_report" / "Hinhve"


def apply() -> None:
    """Recessive axes and grid, thin lines, text in text inks."""
    plt.rcParams.update(
        {
            "font.family": "DejaVu Sans",
            "font.size": 9,
            "axes.edgecolor": TEXT_2,
            "axes.labelcolor": TEXT,
            "axes.titlesize": 10,
            "axes.titlecolor": TEXT,
            "axes.spines.top": False,
            "axes.spines.right": False,
            "axes.grid": True,
            "grid.color": GRID,
            "grid.linewidth": 0.6,
            "xtick.color": TEXT_2,
            "ytick.color": TEXT_2,
            "lines.linewidth": 1.6,
            "legend.frameon": False,
            "legend.fontsize": 8,
            "savefig.dpi": 200,
            "savefig.bbox": "tight",
        }
    )


def style(i: int) -> dict[str, Any]:
    """Color and line style of categorical slot ``i``."""
    return {"color": SERIES[i % len(SERIES)], "linestyle": LINESTYLES[i % len(LINESTYLES)]}


def decimal_comma(fig: Any) -> None:
    """Vietnamese number format on every linear axis: 0,25 instead of 0.25."""
    from matplotlib.ticker import FuncFormatter, ScalarFormatter

    for ax in fig.axes:
        for axis, scale in ((ax.xaxis, ax.get_xscale()), (ax.yaxis, ax.get_yscale())):
            if scale != "linear" or not isinstance(axis.get_major_formatter(), ScalarFormatter):
                continue
            ticks = axis.get_majorticklocs()
            step = min((b - a for a, b in zip(ticks, ticks[1:], strict=False)), default=1.0)
            digits = 0 if step >= 1 else len(f"{step:.10f}".rstrip("0").split(".")[1])
            axis.set_major_formatter(
                FuncFormatter(lambda v, _pos, d=digits: f"{v:.{d}f}".replace(".", ","))
            )


def save(fig: Any, name: str, also: Path | None = None) -> Path:
    """Save into 3_report/Hinhve (and optionally a copy next to the experiment results)."""
    decimal_comma(fig)
    REPORT_FIGURES.mkdir(parents=True, exist_ok=True)
    path = REPORT_FIGURES / name
    fig.savefig(path)
    if also is not None:
        also.mkdir(parents=True, exist_ok=True)
        fig.savefig(also / name)
    plt.close(fig)
    return path
