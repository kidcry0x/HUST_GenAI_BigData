"""Print the LaTeX rows of the Chapter 5 tables from the experiment results (2_results/experiments).

Numbers use the report's Vietnamese format: decimal comma, dot as thousands separator.

    python scripts/experiments/make_tables.py            # every table whose inputs exist
"""

from __future__ import annotations

import csv
import json
import sys
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent))
from hostenv import RESULTS  # noqa: E402


def num(x: float | None, digits: int = 3) -> str:
    if x is None or x != x:  # None or NaN
        return "--"
    text = f"{x:,.{digits}f}"
    return text.replace(",", "X").replace(".", "{,}").replace("X", ".")


def count(x: float | None) -> str:
    return "--" if x is None else f"{int(round(x)):,}".replace(",", ".")


def pct(x: float | None, digits: int = 1) -> str:
    return "--" if x is None else num(100 * x, digits) + "\\%"


def pm(stats: dict[str, float], digits: int = 3) -> str:
    if stats["std"] and stats["std"] >= 10 ** (-digits):
        return f"{num(stats['mean'], digits)} $\\pm$ {num(stats['std'], digits)}"
    return num(stats["mean"], digits)


def load(name: str) -> Any:
    path = RESULTS / name
    return json.loads(path.read_text(encoding="utf-8")) if path.exists() else None


def offline() -> None:
    d = load("offline.json")
    if not d:
        return
    print("% tab:exp-offline")
    m0 = d["m0"]
    print(
        f"M0 luật & {num(m0['pr_auc'])} & {num(m0['roc_auc'])} & {num(m0['precision_at_100'], 2)} & "
        f"{num(m0['recall_at_fpr_1pct'])} & {num(m0['brier'])} & -- & "
        f"{num(m0['latency_p95_ms_per_row'], 4)} & -- \\\\"
    )
    for key, label in (("m1", "M1 LogReg"), ("m2", "M2 LightGBM")):
        m = d[key]
        print(
            f"{label} & {pm(m['pr_auc'])} & {pm(m['roc_auc'])} & {pm(m['precision_at_100'], 2)} & "
            f"{pm(m['recall_at_fpr_1pct'])} & {pm(m['brier'])} & {num(m['train_seconds']['mean'], 1)} & "
            f"{num(m['latency_p95_ms_per_row']['mean'], 3)} & {num(m['model_size_kb']['mean'], 1)} \\\\"
        )
    sub = d.get("subset")
    if sub:
        print(f"% subset with Wikimedia scores: {sub['rows']} rows, {sub['positives']} positives")
        for name, m in sub["metrics"].items():
            print(
                f"{name} (tập con) & {num(m['pr_auc'])} & {num(m['roc_auc'])} & "
                f"{num(m['precision_at_100'], 2)} & {num(m['recall_at_fpr_1pct'])} & {num(m['brier'])} \\\\"
            )
        print(f"% spearman M2 vs Wikimedia: {num(sub['spearman_m2_wikimedia'])}")
        print(f"% coverage: {sub['coverage']}")
    print("% tab:exp-slices")
    sl = d["valid_slices"]
    subm = (sub or {}).get("metrics", {})
    for col, value, label in (
        ("wiki", "enwiki", "enwiki"),
        ("wiki", "viwiki", "viwiki"),
        ("user_kind", "registered", "Người dùng đã đăng ký"),
        ("user_kind", "temporary", "Tài khoản tạm thời"),
    ):
        key = f"pr_auc__{col}_{value}"
        info = sl.get(col, {}).get(value, {"rows": 0, "positives": 0})
        wm = subm.get("Wikimedia", {}).get(key)
        m2_sub = subm.get("M2 LightGBM", {}).get(key)
        print(
            f"{label} & {count(info['rows'])} ({count(info['positives'])}) & "
            f"{pm(d['m1'][key]) if key in d['m1'] else '--'} & "
            f"{pm(d['m2'][key]) if key in d['m2'] else '--'} & {num(wm)} & {num(m2_sub)} \\\\"
        )


def load_test() -> None:
    folder = RESULTS / "locust"
    if not folder.exists():
        return
    print("% tab:exp-load")
    for users in (10, 50, 100, 200):
        path = folder / f"u{users}_stats.csv"
        if not path.exists():
            continue
        with path.open(encoding="utf-8") as handle:
            row = next(r for r in csv.DictReader(handle) if r["Name"] == "/score")
        n, fails = int(row["Request Count"]), int(row["Failure Count"])
        print(
            f"{users} & 1 & {count(float(row['50%']))} & {count(float(row['95%']))} & "
            f"{count(float(row['99%']))} & {num(float(row['Requests/s']), 1)} & "
            f"{num(100 * fails / max(n, 1), 2)} \\\\  % {n} requests"
        )


def label_delay() -> None:
    d = load("label_delay.json")
    if not d:
        return
    print("% tab:exp-window (share of the reverts within 30 days that happen within W)")
    keys = ("1 h", "6 h", "24 h", "48 h", "7 ngày")
    for wiki in ("enwiki", "viwiki"):
        if wiki in d:
            s = d[wiki]["share_within"]
            print(f"{wiki} (D2) & " + " & ".join(pct(s[k]) for k in keys) + " \\\\")
            print(
                f"%   {wiki}: {d[wiki]['revisions']} revisions, revert rate "
                f"{pct(d[wiki]['revert_rate'], 2)}, median {d[wiki]['median_seconds']} s, "
                f"mw-reverted given identity {pct(d[wiki]['tag_given_identity'])}, "
                f"identity given tag {pct(d[wiki]['identity_given_tag'])}"
            )
            s24 = d[wiki]["share_within_of_24h"]
            print("%   of 24h: " + ", ".join(f"{k} {pct(v)}" for k, v in s24.items()))
    on = d.get("online")
    if on:
        for wiki in ("enwiki", "viwiki"):
            if wiki in on:
                w = on[wiki]
                print(
                    f"% online {wiki} (of reverts within {on['censor_hours']} h): "
                    + ", ".join(f"{k} {pct(v)}" for k, v in w["share_within_of_censor"].items())
                    + f"; edits {w['edits_observed']}, reverts {w['reverts_within_censor']}"
                )


def chaos() -> None:
    d = load("chaos/summary.json")
    if not d:
        return
    print("% tab:exp-chaos")
    for sid, s in sorted(d["scenarios"].items()):
        print(
            f"{sid} & {s['succeeded']}/{s['runs']} & {num(s['mttr_mean_s'], 1)} & "
            f"{num(s['mttr_median_s'], 1)} & {num(s['mttr_max_s'], 1)} & {count(s['lost'])} & "
            f"{count(s['duplicates_in_clean'])} \\\\  % dropped by validator: "
            f"{s['duplicates_dropped_by_validator']}, edits in windows {s['edits_in_windows']}"
        )
    print(f"% baseline: {d['baseline']}")


def retrain_window() -> None:
    d = load("retrain_window.json")
    if not d:
        return
    print("% tab:exp-retrain-window")
    for row in d["summary"]:
        print(
            f"{row['window']} ngày & {count(row['train_rows'])} & {num(row['pr_auc_mean'])} "
            f"$\\pm$ {num(row['pr_auc_std'])} & {num(row['train_seconds'], 1)} \\\\  "
            f"% mean rank {row['mean_rank']}, {row['origins']} origins, {row['train_days']} days"
        )


if __name__ == "__main__":
    for section in (offline, load_test, label_delay, chaos, retrain_window):
        section()
        print()
