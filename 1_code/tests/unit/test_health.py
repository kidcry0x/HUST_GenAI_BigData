from __future__ import annotations

from pathlib import Path

import pytest

from wikipulse import health


def test_heartbeat_roundtrip(tmp_path: Path) -> None:
    path = tmp_path / "hb"
    assert not health.check(60, path)
    health.touch_heartbeat(path, now=1000.0)
    assert health.check(60, path, now=1030.0)
    assert not health.check(60, path, now=1100.0)


def test_heartbeat_rate_limit(tmp_path: Path) -> None:
    hb = health.Heartbeat(tmp_path / "hb", min_interval=5)
    hb.beat(now=100.0)
    hb.beat(now=102.0)
    assert (tmp_path / "hb").read_text() == "100.000"
    hb.beat(now=106.0)
    assert (tmp_path / "hb").read_text() == "106.000"


def test_cli(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    path = tmp_path / "hb"
    monkeypatch.setenv("WIKIPULSE_HEARTBEAT_FILE", str(path))
    assert health.heartbeat_path() == path
    assert health.main(["check", "--max-age", "60"]) == 1
    health.touch_heartbeat()
    assert health.main(["check", "--max-age", "60"]) == 0
    assert capsys.readouterr().out.strip().endswith("ok")


def test_corrupt_file(tmp_path: Path) -> None:
    path = tmp_path / "hb"
    path.write_text("not-a-number")
    assert not health.check(60, path)
