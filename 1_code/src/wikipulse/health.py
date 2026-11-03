"""Heartbeat file for liveness probes.

Workers call :func:`touch_heartbeat` on every loop iteration. The probe runs
``python -m wikipulse.health check --max-age 60`` and fails when the file is stale.
"""

from __future__ import annotations

import argparse
import os
import sys
import time
from pathlib import Path

DEFAULT_HEARTBEAT = "/tmp/wikipulse-heartbeat"


def _resolve(path: str | os.PathLike[str] | None) -> Path:
    return Path(path) if path is not None else heartbeat_path()


def heartbeat_path() -> Path:
    """Return the heartbeat file path (``WIKIPULSE_HEARTBEAT_FILE`` overrides the default)."""
    return Path(os.environ.get("WIKIPULSE_HEARTBEAT_FILE", DEFAULT_HEARTBEAT))


class Heartbeat:
    """Rate-limited heartbeat writer (at most one write per ``min_interval`` seconds)."""

    def __init__(
        self, path: str | os.PathLike[str] | None = None, min_interval: float = 5.0
    ) -> None:
        self.path = _resolve(path)
        self.min_interval = min_interval
        self._last = 0.0

    def beat(self, now: float | None = None) -> None:
        """Touch the heartbeat file unless it was touched very recently."""
        now = time.time() if now is None else now
        if now - self._last < self.min_interval:
            return
        touch_heartbeat(self.path, now)
        self._last = now


def touch_heartbeat(path: str | os.PathLike[str] | None = None, now: float | None = None) -> None:
    """Write the current unix time into the heartbeat file."""
    target = _resolve(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(f"{time.time() if now is None else now:.3f}", encoding="utf-8")


def check(
    max_age: float, path: str | os.PathLike[str] | None = None, now: float | None = None
) -> bool:
    """Return ``True`` when the heartbeat exists and is younger than ``max_age`` seconds."""
    target = _resolve(path)
    try:
        value = float(target.read_text(encoding="utf-8").strip())
    except (OSError, ValueError):
        return False
    current = time.time() if now is None else now
    return current - value <= max_age


def main(argv: list[str] | None = None) -> int:
    """CLI entry point: ``python -m wikipulse.health check --max-age 60``."""
    parser = argparse.ArgumentParser(prog="wikipulse.health")
    sub = parser.add_subparsers(dest="command", required=True)
    check_cmd = sub.add_parser("check", help="exit 0 if the heartbeat is fresh")
    check_cmd.add_argument("--max-age", type=float, default=60.0)
    check_cmd.add_argument("--file", type=Path, default=None)
    args = parser.parse_args(argv)
    ok = check(args.max_age, args.file)
    print("ok" if ok else "stale")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
