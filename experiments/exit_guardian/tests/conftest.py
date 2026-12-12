"""Harness: real guardian processes, real workers, real ``SIGKILL``s."""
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

from experiments.exit_guardian import evidence, resolve  # noqa: E402

RECORD_PATHS = {
    evidence.KIND_EXPECTATION: evidence.expectation_path,
    evidence.KIND_LAUNCH: evidence.launch_path,
    evidence.KIND_EXEC: evidence.exec_path,
    evidence.KIND_EXIT: evidence.exit_path,
    evidence.KIND_REFUSAL: evidence.refusal_path,
}


def child_env(extra: dict[str, str] | None = None) -> dict[str, str]:
    environment = {**os.environ, "PYTHONPATH": str(ROOT)}
    environment.pop("PYTHONWARNINGS", None)
    environment.update(extra or {})
    return environment


def stub_argv(*extra: str) -> list[str]:
    return [sys.executable, "-P", str(STUB), *extra]


def wait_until(predicate, timeout: float = 20.0, interval: float = 0.02) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(interval)
    raise AssertionError("condition was not met before the timeout")


def record(state_dir: Path, job_id: str, kind: str):
    return evidence.read(RECORD_PATHS[kind](state_dir, job_id), kind=kind)


def wait_record(state_dir: Path, job_id: str, kind: str, timeout: float = 20.0) -> dict:
    box: dict = {}

    def present() -> bool:
        verdict = record(state_dir, job_id, kind)
        box["verdict"] = verdict
        return verdict.ok

    wait_until(present, timeout=timeout)
    return box["verdict"].payload


def wait_state(state_dir: Path, job_id: str, states, timeout: float = 20.0):
    box: dict = {}

    def reached() -> bool:
        box["resolution"] = resolve.resolve(state_dir, job_id)
        return box["resolution"].state in states

    wait_until(reached, timeout=timeout)
    return box["resolution"]


def worker_pid(state_dir: Path, job_id: str) -> int:
    payload = wait_record(state_dir, job_id, evidence.KIND_EXEC)
    worker = payload.get("worker") or {}
    pid = worker.get("pid")
    assert isinstance(pid, int) and pid > 0, payload
    return pid


class Supervisor:
    """The killable stand-in for a supervisor: it only spawns and then sleeps."""

    def __init__(self, process: subprocess.Popen, guardian_pid: int):
        self.process = process
        self.guardian_pid = guardian_pid

    def kill(self) -> None:
        """``SIGKILL`` the supervisor exactly as a crash would."""
        self.process.kill()
        self.process.wait(timeout=10)

    def stop(self) -> None:
        if self.process.poll() is None:
            self.process.kill()
            self.process.wait(timeout=10)
        try:
            self.process.stdout.close()
            self.process.stderr.close()
        except Exception:
            pass


def start_supervisor(
    state_dir: Path,
    job_id: str,
    worker_argv: list[str],
    *,
    tag: str = "a" * 32,
    generation: str = "generation-1",
    hold: float = 60.0,
    env: dict[str, str] | None = None,
) -> Supervisor:
    command = [
        sys.executable, "-m", "experiments.exit_guardian.launch",
        "--state-dir", str(state_dir), "--job-id", job_id,
        "--tag", tag, "--generation", generation, "--hold", str(hold), "--",
        *worker_argv,
    ]
    process = subprocess.Popen(
        command, cwd=str(ROOT), env=child_env(env),
        stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
        stderr=subprocess.PIPE, text=True, start_new_session=True,
    )
    line = process.stdout.readline()
    if not line:
        stderr = process.stderr.read()
        raise AssertionError(
            f"the supervisor stand-in failed to launch (code {process.wait()}):\n{stderr}"
        )
    payload = json.loads(line)
    return Supervisor(process, payload["guardian_pid"])


@pytest.fixture
def state_dir():
    path = Path(tempfile.mkdtemp(prefix="sxg-", dir="/tmp")).resolve()
    yield path
    shutil.rmtree(path, ignore_errors=True)


@pytest.fixture
def supervisors():
    started: list[Supervisor] = []
    yield started
    for supervisor in started:
        supervisor.stop()


@pytest.fixture
def stray_pids():
    """Best-effort cleanup for worker/guardian processes a test abandons."""
    pids: list[int] = []
    yield pids
    for pid in pids:
        try:
            os.killpg(pid, signal.SIGKILL)
        except (ProcessLookupError, PermissionError):
            pass
        try:
            os.kill(pid, signal.SIGKILL)
        except (ProcessLookupError, PermissionError):
            pass
