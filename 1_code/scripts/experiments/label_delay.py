"""Experiment 2: label delay (time to revert) and the choice of the label window.

D2 = MediaWiki history dumps (snapshot 2026-11): revisions in namespace 0 by non-bot users,
``revision_is_identity_reverted`` and ``revision_seconds_to_identity_revert``. Only revisions
with at least 30 days of follow-up before the snapshot end are used (enwiki: October 2026;
viwiki: January-October 2026), and the share of reverts inside a window W is taken over the
reverts that happen within 30 days. The dumps also carry the current tags, so the identity
revert can be compared with the ``mw-reverted`` tag that WikiPulse uses online.

Online: ``labels.labeled_at - predictions.event_time`` for reverted edits (``mw-reverted``),
right-censored by the short observation time, so only shares among reverts within 24 h are
comparable.

    python scripts/experiments/label_delay.py --dumps ../2_results/data/d2
"""

from __future__ import annotations

import argparse
import bz2
import json
import sys
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent))
from hostenv import RESULTS, load_host_env  # noqa: E402

load_host_env()

import figstyle  # noqa: E402
import numpy as np  # noqa: E402

# 0-based columns of the TSV (78 fields, first is wiki_db), checked on real rows
COL = {
    "entity": 2,
    "type": 3,
    "ts": 4,
    "bot_by": 15,
    "anonymous": 19,
    "temporary": 20,
    "namespace": 33,
    "rev_id": 60,
    "reverted": 72,
    "seconds_to_revert": 74,
    "is_revert": 75,
    "tags": 77,
}
WINDOWS = {"1 h": 3600, "6 h": 6 * 3600, "24 h": 86400, "48 h": 2 * 86400, "7 ngày": 7 * 86400}
HORIZON = 30 * 86400
CENSOR = 12 * 3600  # online observation is shorter than a day
FILES = {
    "enwiki": ("2026-11.enwiki.2026-10.tsv.bz2", "2026-10-01", "2026-11-01"),
    "viwiki": ("2026-11.viwiki.2026.tsv.bz2", "2026-01-01", "2026-11-01"),
}


def scan(path: Path, start: str, end: str) -> dict[str, Any]:
    """Revert delays and tag agreement of content-namespace, non-bot revisions in [start, end)."""
    delays: list[int] = []
    total = reverted = tagged = both = 0
    with bz2.open(path, "rt", encoding="utf-8", errors="replace") as handle:
        for line in handle:
            p = line.rstrip("\n").split("\t")
            if len(p) < 78 or p[COL["entity"]] != "revision" or p[COL["type"]] != "create":
                continue
            if p[COL["namespace"]] != "0" or p[COL["bot_by"]]:
                continue
            ts = p[COL["ts"]][:10]
            if not (start <= ts < end):
                continue
            total += 1
            is_reverted = p[COL["reverted"]] == "true"
            has_tag = "mw-reverted" in p[COL["tags"]].split(",")
            tagged += has_tag
            if is_reverted:
                reverted += 1
                both += has_tag
                seconds = p[COL["seconds_to_revert"]]
                if seconds:
                    delays.append(int(seconds))
    d = np.asarray(delays, dtype=np.int64)
    within = d[d <= HORIZON]
    return {
        "period": [start, end],
        "revisions": total,
        "identity_reverted": reverted,
        "revert_rate": reverted / max(total, 1),
        "mw_reverted_tagged": tagged,
        "tag_given_identity": both / max(reverted, 1),
        "identity_given_tag": both / max(tagged, 1),
        "reverts_within_30d": int(within.size),
        "share_within": {k: float((within <= v).mean()) for k, v in WINDOWS.items()},
        "share_within_of_24h": {
            k: float((within[within <= 86400] <= v).mean())
            for k, v in WINDOWS.items()
            if v <= 86400
        },
        "median_seconds": float(np.median(within)) if within.size else None,
        "delays": within,
    }


def censored_shares(delays: np.ndarray, horizon: float = CENSOR) -> dict[str, float]:
    """Share of the reverts within ``horizon`` that happen within each shorter window."""
    inside = delays[delays <= horizon]
    return {k: float((inside <= v).mean()) for k, v in WINDOWS.items() if v < horizon}


def online() -> dict[str, Any]:
    """Online delays (``mw-reverted`` event time minus edit time), per wiki.

    Right-censored: an edit made t hours ago can only show reverts faster than t. Only edits
    observed for at least CENSOR seconds enter the shares, which are taken among the reverts
    within CENSOR, as for D2 (``censored_shares``).
    """
    import psycopg

    from wikipulse.config import get_settings

    query = """
        select p.wiki, extract(epoch from (l.labeled_at - p.event_time)),
               p.event_time <= now() - make_interval(secs => %s)
        from labels l join predictions p using (wiki, rev_id)
        where l.reverted and l.labeled_at >= p.event_time
    """
    with psycopg.connect(get_settings().postgres_dsn) as conn:
        rows = conn.execute(query, (CENSOR,)).fetchall()
        span = conn.execute("select min(event_time), max(event_time) from predictions").fetchone()
        observed = dict(
            conn.execute(
                "select wiki, count(*) from predictions where event_time <= now() - make_interval(secs => %s) group by wiki",
                (CENSOR,),
            ).fetchall()
        )
    out: dict[str, Any] = {
        "observed_from": str(span[0]) if span else None,
        "observed_to": str(span[1]) if span else None,
        "censor_hours": CENSOR / 3600,
    }
    for wiki in sorted({r[0] for r in rows}):
        d = np.asarray([float(r[1]) for r in rows if r[0] == wiki and r[2]])
        out[wiki] = {
            "edits_observed": int(observed.get(wiki, 0)),
            "reverts_within_censor": int((d <= CENSOR).sum()),
            "share_within_of_censor": censored_shares(d),
            "median_seconds_within_censor": float(np.median(d[d <= CENSOR])) if d.size else None,
            "delays": d[d <= CENSOR],
        }
    return out


def plot(d2: dict[str, np.ndarray], censored: dict[str, np.ndarray]) -> Path:
    """(a) CDF of the D2 revert delays over 30 days; (b) CDF among reverts within 12 h."""
    import matplotlib.pyplot as plt

    figstyle.apply()
    fig, (left, right) = plt.subplots(
        1, 2, figsize=(7.2, 3.0), gridspec_kw={"width_ratios": [3, 2]}
    )
    for ax, series, xmax, title in (
        (left, d2, HORIZON, "(a) D2: mọi lần hoàn tác trong 30 ngày"),
        (right, censored, CENSOR, "(b) Chỉ các lần hoàn tác trong 12 giờ"),
    ):
        for label, delays in series.items():
            i = list({**d2, **censored}).index(label)
            x = np.sort(np.maximum(delays, 1))
            y = np.arange(1, x.size + 1) / x.size
            n = f"{x.size:,}".replace(",", ".")
            ax.plot(x, y, label=f"{label} (n={n})", **figstyle.style(i))
        for name, seconds in WINDOWS.items():
            if seconds > xmax:
                continue
            ax.axvline(seconds, color=figstyle.TEXT_2, linewidth=0.6, linestyle=(0, (2, 2)))
            ax.annotate(
                name,
                (seconds, 0.02),
                xytext=(2, 0),
                textcoords="offset points",
                fontsize=7,
                color=figstyle.TEXT_2,
                rotation=90,
                va="bottom",
            )
        ax.set_xscale("log")
        ax.set_xlim(10, xmax)
        ax.set_ylim(0, 1)
        ax.set_title(title, fontsize=9)
        ax.set_xlabel("Thời gian đến khi bị hoàn tác (giây, thang log)")
        ax.legend(loc="upper left", fontsize=7)
    left.set_ylabel("Tỉ lệ tích lũy")
    fig.tight_layout()
    return figstyle.save(fig, "exp_label_delay.png", also=RESULTS)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dumps", default=str(RESULTS.parent / "data" / "d2"))
    parser.add_argument("--out", default=str(RESULTS / "label_delay.json"))
    parser.add_argument("--wikis", default=",".join(FILES))
    parser.add_argument("--cache", default=str(RESULTS / "label_delay_{wiki}.npz"))
    args = parser.parse_args()
    result: dict[str, Any] = {}
    curves: dict[str, np.ndarray] = {}
    for wiki in args.wikis.split(","):
        name, start, end = FILES[wiki]
        cache = Path(args.cache.format(wiki=wiki))
        if cache.exists():  # a dump scan takes minutes: reuse it
            saved = np.load(cache, allow_pickle=True)
            curves[f"{wiki} (D2)"] = saved["delays"]
            result[wiki] = json.loads(str(saved["stats"]))
            continue
        path = Path(args.dumps) / name
        if not path.exists():
            print(f"missing {path}, skipped")
            continue
        stats = scan(path, start, end)
        curves[f"{wiki} (D2)"] = stats.pop("delays")
        result[wiki] = stats
        np.savez(cache, delays=curves[f"{wiki} (D2)"], stats=json.dumps(stats))
        print(wiki, json.dumps({k: v for k, v in stats.items() if k != "share_within_of_24h"}))
    censored: dict[str, np.ndarray] = {}
    for label, delays in curves.items():
        wiki = label.split()[0]
        result[wiki]["share_within_of_censor"] = censored_shares(delays)
        censored[label] = delays[delays <= CENSOR]
    stream = online()
    for wiki in ("enwiki", "viwiki"):
        if wiki in stream and len(stream[wiki]["delays"]) >= 100:
            censored[f"{wiki} trực tuyến"] = stream[wiki]["delays"]
        if wiki in stream:
            stream[wiki].pop("delays")
    result["online"] = stream
    figure = plot(curves, censored)
    Path(args.out).write_text(json.dumps(result, indent=2), encoding="utf-8")
    print(json.dumps(result, indent=2))
    print(f"-> {args.out}, {figure}")


if __name__ == "__main__":
    main()
