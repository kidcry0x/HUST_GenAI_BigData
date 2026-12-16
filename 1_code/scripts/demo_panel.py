"""Demo panel: run the five bad-day scenarios from buttons on the demo portal.

Host-side HTTP server, standard library only. The portal page ``/kich-ban``
(``deploy/demo/portal/kich-ban.html``) calls it through the demo gateway (``/panel/...`` ->
``host.docker.internal:18099``), so the buttons sit behind the same login as every demo page. The
server itself listens on 127.0.0.1 only.

Each button runs one fixed command: the chaos scripts of the experiments, with demo-sized
settings. The browser sends a scenario id, never a command, and a POST must carry the header
``X-WikiPulse-Panel: 1`` (a cross-site form cannot set it). One scenario runs at a time. Logs go
to ``.cache/demo/runs/``. "Dừng và khôi phục" kills the running scenario (its whole process tree)
and then runs ``scripts/chaos/restore-demo.sh``, which undoes whatever it left behind.

    make demo-panel                      (python scripts/demo_panel.py [--port 18099])
"""

from __future__ import annotations

import argparse
import json
import os
import re
import shutil
import signal
import subprocess
import sys
import threading
import time
from dataclasses import dataclass, field
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]  # 1_code
RUNS = ROOT / ".cache" / "demo" / "runs"
HEADER = "X-WikiPulse-Panel"
KEEP_LINES = 600
K8S = "source .tools/env.sh >/dev/null && "


@dataclass(frozen=True)
class Scenario:
    """One button: a fixed bash command run from ``1_code/``."""

    id: str
    title: str
    target: str
    command: str
    timeout_s: int


SCENARIOS: dict[str, Scenario] = {
    s.id: s
    for s in [
        Scenario(
            "garbage",
            "Dữ liệu rác",
            "compose",
            "TARGET=compose COUNT=1000 TIMEOUT=240 bash scripts/chaos/inject-malformed-events.sh",
            300,
        ),
        Scenario(
            "oversized",
            "Dữ liệu quá lớn",
            "compose",
            "TARGET=compose TIMEOUT=240 bash scripts/chaos/inject-oversized-events.sh",
            300,
        ),
        Scenario(
            "late",
            "Dữ liệu đến trễ (cắt mạng 60 s)",
            "compose",
            "TARGET=compose DURATION=60 TIMEOUT=240 bash scripts/chaos/network-partition.sh",
            360,
        ),
        Scenario(
            "bad-model",
            "Mô hình lỗi (canary)",
            "k8s",
            K8S + "TARGET=k8s BAD_VERSION=7 TIMEOUT=420 bash scripts/chaos/deploy-bad-model.sh",
            540,
        ),
        Scenario(
            "burst",
            "Tải tăng ×50 (KEDA)",
            "k8s",
            K8S + '"$PANEL_PYTHON" scripts/experiments/k8s_keda.py --factors 50 --duration 120 '
            '--settle 180 --out "$PANEL_RUN_DIR/keda-$PANEL_RUN_ID.json"',
            600,
        ),
    ]
}
RESTORE = Scenario("restore", "Khôi phục", "both", K8S + "bash scripts/chaos/restore-demo.sh", 180)


def find_bash() -> str:
    """Git Bash on Windows (never WSL's System32 bash), plain bash elsewhere."""
    if os.environ.get("DEMO_PANEL_BASH"):
        return os.environ["DEMO_PANEL_BASH"]
    if os.name == "nt":
        for base in (os.environ.get("PROGRAMFILES", r"C:\Program Files"), r"C:\Program Files"):
            candidate = Path(base) / "Git" / "bin" / "bash.exe"
            if candidate.exists():
                return str(candidate)
    found = shutil.which("bash")
    if not found:
        sys.exit("bash not found: set DEMO_PANEL_BASH")
    return found


@dataclass
class Run:
    """The latest run of one scenario."""

    scenario: Scenario
    run_id: str
    log_path: Path
    started: float = field(default_factory=time.time)
    proc: subprocess.Popen[str] | None = None
    lines: list[str] = field(default_factory=list)
    finished: float | None = None
    exit_code: int | None = None
    stopped: bool = False

    @property
    def state(self) -> str:
        if self.finished is None:
            return "running"
        if self.stopped:
            return "stopped"
        return "ok" if self.exit_code == 0 else "failed"

    def summary(self) -> list[str]:
        """The report block the chaos scripts print at the end (or the KEDA summary line)."""
        for i, line in enumerate(self.lines):
            if line.startswith("=== Chaos experiment"):
                block = [line]
                for x in self.lines[i + 1 :]:
                    if not x.startswith("  "):  # the report's rows are indented; it ends there
                        break
                    block.append(x)
                return block
        for line in reversed(self.lines):
            text = line.strip()
            if text.startswith("{") and '"peak_replicas"' in text:
                try:
                    s = json.loads(text)
                except json.JSONDecodeError:
                    break
                keys = ("rate", "messages", "peak_lag", "peak_replicas", "reaction_s",
                        "second_pod_ready_s", "drain_s", "p95_s")  # fmt: skip
                return [f"{k}: {s.get(k)}" for k in keys]
        return []

    def as_dict(self, tail: int = 40) -> dict[str, Any]:
        end = self.finished or time.time()
        return {
            "run_id": self.run_id,
            "state": self.state,
            "started": datetime.fromtimestamp(self.started).strftime("%H:%M:%S"),
            "elapsed_s": round(end - self.started, 1),
            "exit_code": self.exit_code,
            "summary": self.summary(),
            "tail": self.lines[-tail:],
            "log": str(self.log_path.relative_to(ROOT)),
        }


class Panel:
    """Starts scenarios one at a time and keeps the latest run of each."""

    def __init__(self, bash: str) -> None:
        self.bash = bash
        self.lock = threading.Lock()
        self.runs: dict[str, Run] = {}
        self.current: Run | None = None
        RUNS.mkdir(parents=True, exist_ok=True)

    def busy(self) -> Run | None:
        return self.current if self.current and self.current.finished is None else None

    def start(self, scenario: Scenario, force: bool = False) -> Run:
        with self.lock:
            if self.busy() and not force:
                raise RuntimeError("busy")
            run_id = datetime.now().strftime("%Y%m%d-%H%M%S")
            run = Run(scenario, run_id, RUNS / f"{run_id}-{scenario.id}.log")
            env = dict(os.environ)
            py_dir = str(Path(sys.executable).parent)
            env["PATH"] = os.pathsep.join([py_dir, str(Path(py_dir) / "Scripts"), env["PATH"]])
            env.update(
                PYTHONIOENCODING="utf-8",
                PYTHONUNBUFFERED="1",
                PANEL_PYTHON=Path(sys.executable).as_posix(),
                PANEL_RUN_DIR=RUNS.as_posix(),
                PANEL_RUN_ID=run_id,
            )
            kwargs: dict[str, Any] = {}
            if os.name == "nt":
                kwargs["creationflags"] = subprocess.CREATE_NEW_PROCESS_GROUP
            else:
                kwargs["start_new_session"] = True
            run.proc = subprocess.Popen(  # noqa: S603 - fixed commands only
                [self.bash, "-c", scenario.command],
                cwd=ROOT,
                env=env,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                stdin=subprocess.DEVNULL,
                text=True,
                encoding="utf-8",
                errors="replace",
                **kwargs,
            )
            self.runs[scenario.id] = run
            self.current = run
        threading.Thread(target=self._pump, args=(run,), daemon=True).start()
        threading.Thread(target=self._wait, args=(run,), daemon=True).start()
        threading.Thread(target=self._watchdog, args=(run,), daemon=True).start()
        print(f"[{run.run_id}] start {scenario.id}: {scenario.command}", flush=True)
        return run

    def _pump(self, run: Run) -> None:
        """Copy the output to the log. Runs until EOF, which can come later than the exit of bash:
        a child that outlives a stopped script (Git Bash's `sleep`) keeps the pipe open."""
        assert run.proc is not None and run.proc.stdout is not None
        with run.log_path.open("w", encoding="utf-8") as log:
            log.write(f"$ {run.scenario.command}\n")
            for line in run.proc.stdout:
                line = line.rstrip("\n")
                log.write(line + "\n")
                log.flush()
                with self.lock:
                    run.lines.append(line)
                    del run.lines[:-KEEP_LINES]
            run.proc.wait()
            log.write(f"# exit {run.proc.returncode}{' (stopped)' if run.stopped else ''}\n")

    def _wait(self, run: Run) -> None:
        """The run is over when bash exits (not when the output pipe closes)."""
        assert run.proc is not None
        code = run.proc.wait()
        with self.lock:
            run.exit_code, run.finished = code, time.time()
        print(f"[{run.run_id}] {run.scenario.id} finished: {run.state}", flush=True)

    def _watchdog(self, run: Run) -> None:
        deadline = run.started + run.scenario.timeout_s
        while run.finished is None:
            if time.time() > deadline:
                with self.lock:
                    run.lines.append(f"(panel) quá {run.scenario.timeout_s} s, dừng kịch bản")
                self.kill(run)
                return
            time.sleep(1)

    def kill(self, run: Run) -> None:
        if run.proc is None or run.finished is not None:
            return
        run.stopped = True
        if sys.platform == "win32":
            subprocess.run(  # noqa: S603
                ["taskkill", "/T", "/F", "/PID", str(run.proc.pid)],  # noqa: S607
                capture_output=True,
                check=False,
            )
        else:
            os.killpg(run.proc.pid, signal.SIGTERM)

    def stop_and_restore(self) -> Run:
        running = self.busy()
        if running:
            self.kill(running)
            for _ in range(20):
                if running.finished is not None:
                    break
                time.sleep(0.5)
        # Always restore, even if the stopped script has not exited yet.
        return self.start(RESTORE, force=True)

    def state(self) -> dict[str, Any]:
        with self.lock:
            busy = self.busy()
            return {
                "busy": busy.scenario.id if busy else None,
                "scenarios": [
                    {
                        "id": s.id,
                        "title": s.title,
                        "target": s.target,
                        "run": self.runs[s.id].as_dict() if s.id in self.runs else None,
                    }
                    for s in [*SCENARIOS.values(), RESTORE]
                ],
            }


class Handler(BaseHTTPRequestHandler):
    """``/panel/api/{state,run/<id>,stop,restore,log/<id>}``."""

    panel: Panel

    def _send(self, code: int, body: Any, content_type: str = "application/json") -> None:
        data = (json.dumps(body, ensure_ascii=False) if content_type == "application/json"
                else str(body)).encode("utf-8")  # fmt: skip
        self.send_response(code)
        self.send_header("Content-Type", f"{content_type}; charset=utf-8")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self) -> None:  # noqa: N802 - http.server API
        path = self.path.split("?", 1)[0]
        if path == "/panel/api/state":
            self._send(200, self.panel.state())
        elif m := re.fullmatch(r"/panel/api/log/([a-z-]+)", path):
            run = self.panel.runs.get(m.group(1))
            if run is None:
                self._send(404, {"error": "no run yet"})
            else:
                self._send(200, run.log_path.read_text("utf-8", "replace"), "text/plain")
        else:
            self._send(404, {"error": "not found"})

    def do_POST(self) -> None:  # noqa: N802 - http.server API
        if self.headers.get(HEADER) != "1":
            self._send(403, {"error": f"missing {HEADER} header"})
            return
        path = self.path.split("?", 1)[0]
        try:
            if m := re.fullmatch(r"/panel/api/run/([a-z-]+)", path):
                scenario = SCENARIOS.get(m.group(1))
                if scenario is None:
                    self._send(404, {"error": "unknown scenario"})
                    return
                run = self.panel.start(scenario)
            elif path == "/panel/api/stop":
                run = self.panel.stop_and_restore()
            elif path == "/panel/api/restore":
                run = self.panel.start(RESTORE)
            else:
                self._send(404, {"error": "not found"})
                return
        except RuntimeError:
            busy = self.panel.busy()
            self._send(409, {"error": "busy", "busy": busy.scenario.id if busy else None})
            return
        self._send(202, {"ok": True, "run": run.as_dict()})

    def log_message(self, fmt: str, *args: Any) -> None:
        if not self.path.startswith("/panel/api/state"):
            super().log_message(fmt, *args)


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=int(os.environ.get("DEMO_PANEL_PORT", "18099")))
    args = ap.parse_args()
    Handler.panel = Panel(find_bash())
    server = ThreadingHTTPServer((args.host, args.port), Handler)
    print(
        f"demo panel on http://{args.host}:{args.port}/panel/api/state (bash: {Handler.panel.bash})"
    )
    print("portal page: /kich-ban on the demo portal; Ctrl+C to stop", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        running = Handler.panel.busy()
        if running:
            print(f"stopping {running.scenario.id}; run scripts/chaos/restore-demo.sh if needed")
            Handler.panel.kill(running)


if __name__ == "__main__":
    main()
