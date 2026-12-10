"""Isolated harness: real supervisor processes, real stub workers, real sockets."""
from __future__ import annotations

import json
import os
from pathlib import Path
import shutil
import signal
import subprocess
import sys
import tempfile
import time

import pytest

ROOT = Path(__file__).resolve().parents[3]
STUB = Path(__file__).resolve().parents[1] / "stub_worker.py"
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from experiments.supervisor.client import SupervisorClient, SupervisorUnavailable  # noqa: E402


def toml_string(value: str) -> str:
    return json.dumps(str(value))


def stub_argv(*extra: str) -> list[str]:
    """A stub worker whose prompt is transported as one literal argv item."""
    return [sys.executable, "-P", str(STUB), "--prompt", "{prompt}", *extra]


def worker_toml(name: str, argv: list[str], timeout: float) -> str:
    rendered = ", ".join(toml_string(item) for item in argv)
    return (
        "[[workers]]\n"
        f"name = {toml_string(name)}\n"
        f"argv = [{rendered}]\n"
        f"timeout = {timeout}\n"
    )


class Harness:
    """Owns one supervisor process and the short-path state directory it uses."""

    def __init__(self, state_dir: Path, config_path: Path):
        self.state_dir = state_dir
        self.config_path = config_path
        self.client = SupervisorClient(state_dir / "supervisor.sock", state_dir)
        self.process: subprocess.Popen | None = None
        self._log = None

    # -- process control ---------------------------------------------------
    def start(self, timeout: float = 15.0) -> "Harness":
        self._log = (self.state_dir / "test-supervisor.log").open("ab")
        env = {**os.environ, "PYTHONPATH": str(ROOT)}
        env.pop("PYTHONWARNINGS", None)
        self.process = subprocess.Popen(
            [sys.executable, "-m", "experiments.supervisor.supervisor", "run",
             "--config", str(self.config_path)],
            cwd=str(ROOT), stdout=self._log, stderr=self._log,
            stdin=subprocess.DEVNULL, start_new_session=True, env=env,
        )
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if self.process.poll() is not None:
                raise AssertionError(
                    f"supervisor exited with {self.process.returncode}:\n{self.log_tail()}"
                )
            try:
                self.client.ping(timeout=0.25)
                return self
            except SupervisorUnavailable:
                time.sleep(0.02)
        raise AssertionError(f"supervisor not ready:\n{self.log_tail()}")

    def log_tail(self, limit: int = 4000) -> str:
        try:
            return (self.state_dir / "test-supervisor.log").read_text(
                errors="replace"
            )[-limit:]
        except OSError:
            return "<no log>"

    def kill(self) -> None:
        assert self.process is not None
        self.process.kill()
        self.process.wait(timeout=10)

    def stop(self) -> None:
        assert self.process is not None
        self.client.stop()
        self.process.wait(timeout=15)

    def shutdown(self) -> None:
        if self.process is not None and self.process.poll() is None:
            try:
                self.client.stop()
            except (SupervisorUnavailable, Exception):
                pass
            try:
                self.process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self.process.kill()
                self.process.wait(timeout=5)
        if self._log is not None and not self._log.closed:
            self._log.close()

    # -- helpers -----------------------------------------------------------
    def wait_state(self, job_id: str, states, timeout: float = 15.0,
                   offset: int = 0) -> dict:
        deadline = time.monotonic() + timeout
        payload: dict = {}
        while time.monotonic() < deadline:
            payload = self.client.result(job_id, offset)
            if payload["state"] in states:
                return payload
            time.sleep(0.05)
        raise AssertionError(f"job {job_id} stayed in {payload.get('state')!r}")


@pytest.fixture
def harness_factory():
    """Build a supervisor with the given workers/workspaces in a short path.

    ``/var/folders`` temp roots are long enough to matter for ``sun_path``, so
    the state directory is a short ``/tmp`` path and is always cleaned up.
    """
    state_dirs: list[Path] = []
    harnesses: list[Harness] = []

    def build(workers: dict[str, dict], workspaces: dict[str, Path],
              supervisor_extra: dict | None = None) -> Harness:
        state_dir = Path(tempfile.mkdtemp(prefix="sy-", dir="/tmp")).resolve()
        state_dirs.append(state_dir)
        config = state_dir / "supervisor.toml"
        supervisor_table = {"state_dir": str(state_dir), **(supervisor_extra or {})}
        lines = ["[supervisor]"]
        lines += [f"{key} = {json.dumps(value)}" for key, value in supervisor_table.items()]
        for name, spec in workers.items():
            lines.append(worker_toml(name, spec["argv"], spec["timeout"]))
        lines.append("[workspaces]")
        lines += [f"{name} = {toml_string(path)}" for name, path in workspaces.items()]
        config.write_text("\n".join(lines) + "\n")
        harness = Harness(state_dir, config)
        harnesses.append(harness)
        return harness

    yield build
    for harness in harnesses:
        harness.shutdown()
    for state_dir in state_dirs:
        shutil.rmtree(state_dir, ignore_errors=True)


@pytest.fixture
def worktrees(tmp_path):
    created: dict[str, Path] = {}

    def make(name: str) -> Path:
        root = tmp_path / name
        root.mkdir()
        (root / ".git").mkdir()
        created[name] = root
        return root

    return make


@pytest.fixture
def clean_pids():
    """Best-effort cleanup for stub processes a test intentionally abandons."""
    pids: list[int] = []
    yield pids
    for pid in pids:
        for pgid in (pid,):
            try:
                os.killpg(pgid, signal.SIGKILL)
            except (ProcessLookupError, PermissionError):
                pass
        try:
            os.kill(pid, signal.SIGKILL)
        except (ProcessLookupError, PermissionError):
            pass
