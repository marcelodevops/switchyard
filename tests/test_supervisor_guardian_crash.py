"""Acceptance test for guardian-backed launch: a supervisor crash cannot lose the exit.

The scenario is the one the guardian exists for.  A real supervisor process, a
real guardian, a real collector and a real stub worker take part; the only thing
this file supplies is the stub's behaviour.  The worker is gated so the
``SIGKILL`` provably lands while the worker is alive and the supervisor has
already lost it, and the worker then exits with a known nonzero code so the
durable exit record has a specific value to carry.

After the crash nothing is asked of the supervisor's in-memory state: the
verification runs in a separate interpreter that reads only the durable
evidence directory and the durable output store.  Startup journal recovery is
deliberately not exercised here - the question is what the guardian published,
not what a restarted supervisor does with it.
"""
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

from switchyard.supervisor import SupervisorClient
from switchyard.supervisor import execution_evidence as evidence
from switchyard.supervisor import identity

#: The stub's exit code.  Nonzero and distinctive, so a confirmed exit cannot be
#: confused with a success or with any incidental termination.
WORKER_EXIT_CODE = 7

SRC = Path(__file__).resolve().parents[1] / "src"

#: Reads one job's durable evidence and durable output in a fresh interpreter.
#: It exits after printing, so each invocation observes only what a crash
#: survivor could observe: files on disk.
READER = """\
import json
import sys
from pathlib import Path

from switchyard.supervisor import OutputStore
from switchyard.supervisor import execution_evidence as evidence

state_dir, job_id, launch_log = sys.argv[1:4]
observed = evidence.inspect(Path(state_dir), job_id)
chunk = OutputStore(Path(state_dir) / "logs").read(job_id)
launches = Path(launch_log).read_text(encoding="utf-8").split()
print(json.dumps({
    "outcome": observed.outcome,
    "resolved": observed.resolved,
    "execution_confirmed": observed.execution_confirmed,
    "execve": observed.execve,
    "basis": observed.basis,
    "termination": observed.termination,
    "detail": observed.detail,
    "records": {kind: record.state for kind, record in observed.records.items()},
    "output": chunk.text,
    "output_finalized": chunk.finalized,
    "launch_count": len(launches),
}))
"""


def _make_state_dir() -> Path:
    return Path(tempfile.mkdtemp(prefix="sy-guardian-crash-", dir="/tmp")).resolve()


def _write_worker(
    path: Path, *, started: Path, gate: Path, launches: Path
) -> Path:
    """A stub worker that proves it started, waits, then fails after the crash."""
    path.write_text(
        f"#!{sys.executable}\n"
        "import os\n"
        "import pathlib\n"
        "import sys\n"
        "import time\n"
        f"with pathlib.Path({str(launches)!r}).open('a') as log:\n"
        "    log.write(f'{os.getpid()}\\n')\n"
        f"pathlib.Path({str(started)!r}).write_text(str(os.getpid()))\n"
        "sys.stdout.write('before-kill\\n')\n"
        "sys.stdout.flush()\n"
        f"gate = pathlib.Path({str(gate)!r})\n"
        "deadline = time.monotonic() + 30.0\n"
        "while not gate.exists() and time.monotonic() < deadline:\n"
        "    time.sleep(0.02)\n"
        "sys.stdout.write('during-downtime\\n')\n"
        "sys.stdout.flush()\n"
        "sys.stderr.write('downtime-stderr\\n')\n"
        "sys.stderr.flush()\n"
        f"raise SystemExit({WORKER_EXIT_CODE})\n",
        encoding="utf-8",
    )
    os.chmod(path, 0o755)
    return path


def _write_workers_toml(path: Path, bin_path: Path) -> Path:
    path.write_text(
        "\n".join([
            "[[workers]]",
            'name = "fake-agy"',
            'kind = "agy"',
            'capabilities = ["code"]',
            f"bin_path = {json.dumps(str(bin_path))}",
            "timeout = 30",
        ]) + "\n",
        encoding="utf-8",
    )
    return path


def _write_supervisor_toml(
    state_dir: Path, workspace: Path, workers_cfg: Path
) -> Path:
    lines = [
        "[supervisor]",
        f"state_dir = {json.dumps(str(state_dir))}",
        f"workers_config = {json.dumps(str(workers_cfg))}",
        "guardian_enabled = true",
        "heartbeat_interval = 0.05",
        "[workspaces]",
        f"w1 = {json.dumps(str(workspace))}",
    ]
    cfg = state_dir / "supervisor.toml"
    cfg.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return cfg


def _start_supervisor(
    cfg_path: Path, state_dir: Path
) -> tuple[subprocess.Popen, SupervisorClient]:
    log_path = state_dir / "supervisor-test.log"
    with log_path.open("ab") as log_file:
        proc = subprocess.Popen(
            [
                sys.executable, "-m", "switchyard.supervisor.server",
                "run", "--config", str(cfg_path),
            ],
            stdout=log_file,
            stderr=log_file,
            stdin=subprocess.DEVNULL,
            start_new_session=True,
            env={**os.environ, "PYTHONPATH": str(SRC)},
        )
    client = SupervisorClient(state_dir / "supervisor.sock", state_dir)
    deadline = time.monotonic() + 15.0
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            try:
                log = log_path.read_text(encoding="utf-8")
            except OSError:
                log = ""
            raise AssertionError(
                f"supervisor exited early ({proc.returncode}): {log}"
            )
        try:
            client.ping(timeout=1.0)
            return proc, client
        except Exception:
            time.sleep(0.05)
    _stop_supervisor(proc, client)
    raise AssertionError("supervisor did not become ready")


def _stop_supervisor(
    proc: subprocess.Popen, client: SupervisorClient | None
) -> None:
    if proc.poll() is not None:
        return
    if client is not None:
        try:
            client.stop(timeout=2.0)
            proc.wait(timeout=5)
            return
        except Exception:
            pass
    proc.kill()
    proc.wait(timeout=5)


def _kill_identity(pid, token: str | None) -> None:
    """SIGKILL a process this test started, but only while it is still that process.

    The start token makes a reused pid safe to ignore: a different process may
    own the number, and it is not ours to kill.
    """
    if not isinstance(pid, int) or pid <= 0 or not token:
        return
    if identity.start_token(pid) != token:
        return
    try:
        os.kill(pid, signal.SIGKILL)
    except OSError:
        pass


def _observe(reader: Path, state_dir: Path, job_id: str, launches: Path) -> dict:
    completed = subprocess.run(
        [sys.executable, str(reader), str(state_dir), job_id, str(launches)],
        env={**os.environ, "PYTHONPATH": str(SRC)},
        capture_output=True, text=True, timeout=30,
    )
    if completed.returncode != 0:
        raise AssertionError(
            f"the fresh observer process failed: {completed.stderr}"
        )
    return json.loads(completed.stdout)


def _await_observation(
    reader: Path,
    state_dir: Path,
    job_id: str,
    launches: Path,
    *,
    timeout: float = 30.0,
) -> dict:
    """Poll with fresh reader processes until the evidence and output settle."""
    deadline = time.monotonic() + timeout
    while True:
        view = _observe(reader, state_dir, job_id, launches)
        if view["resolved"] and view["output_finalized"]:
            return view
        if time.monotonic() >= deadline:
            return view
        time.sleep(0.05)


def test_supervisor_sigkill_leaves_confirmed_exit_evidence_and_downtime_output(
    tmp_path: Path,
) -> None:
    """SIGKILL the supervisor mid-job, then verify the exit from a fresh process."""
    state_dir = _make_state_dir()
    workspace = tmp_path / "ws"
    (workspace / ".git").mkdir(parents=True)
    started = tmp_path / "worker.started"
    gate = tmp_path / "worker.gate"
    launches = tmp_path / "worker.launches"
    reader = tmp_path / "observe.py"
    reader.write_text(READER, encoding="utf-8")

    worker_bin = _write_worker(
        tmp_path / "worker_crash.py",
        started=started, gate=gate, launches=launches,
    )
    workers_cfg = _write_workers_toml(tmp_path / "workers.toml", worker_bin)
    cfg_path = _write_supervisor_toml(state_dir, workspace, workers_cfg)

    supervisor: subprocess.Popen | None = None
    client: SupervisorClient | None = None
    job_id: str | None = None
    collector_owned: tuple[int | None, str | None] = (None, None)
    guardian_owned: tuple[int | None, str | None] = (None, None)
    try:
        supervisor, client = _start_supervisor(cfg_path, state_dir)
        submitted = client.submit("fake-agy", "w1", "crash acceptance")
        job_id = submitted["job_id"]
        collector_pid = submitted.get("collector_pid")
        if isinstance(collector_pid, int) and collector_pid > 0:
            collector_owned = (collector_pid, identity.start_token(collector_pid))

        # The marker is the worker's own claim to have started; the launch
        # record is the guardian's durable claim to own it.  Both must be true
        # before the supervisor is killed, or the scenario proves nothing.
        deadline = time.monotonic() + 15.0
        while not started.exists() and time.monotonic() < deadline:
            time.sleep(0.02)
        assert started.exists(), "the stub worker never started"
        launch = evidence.read_record(
            evidence.record_path(state_dir, job_id, evidence.LAUNCH),
            kind=evidence.LAUNCH,
        )
        assert launch.ok, f"the guardian did not publish a launch record: {launch.detail}"
        guardian = (launch.payload or {}).get("guardian") or {}
        guardian_owned = (guardian.get("pid"), guardian.get("start_token"))

        supervisor.send_signal(signal.SIGKILL)
        assert supervisor.wait(timeout=5) == -signal.SIGKILL
        supervisor = None

        # Only now does the worker produce its remaining output and fail.
        gate.write_text("go", encoding="utf-8")

        view = _await_observation(reader, state_dir, job_id, launches)
        assert view["resolved"] is True, (
            f"the crash left no resolved outcome ({view['outcome']}: {view['detail']})"
        )
        assert view["outcome"] == evidence.FAILED, view
        assert view["execution_confirmed"] is True, view
        assert view["execve"] == evidence.EXECVE_CONFIRMED, view
        assert view["basis"] == evidence.BASIS_CHILD_EXIT, view
        assert view["termination"] == {
            "outcome": "exited", "exit_code": WORKER_EXIT_CODE,
        }, view
        assert view["records"]["launch"] == evidence.OK, view
        assert view["records"]["exec"] == evidence.OK, view
        assert view["records"]["exit"] == evidence.OK, view

        assert view["output_finalized"] is True, view
        assert "before-kill" in view["output"], view
        assert "during-downtime" in view["output"], view
        assert "downtime-stderr" in view["output"], view
        assert view["launch_count"] == 1, (
            f"the guardian launched the worker {view['launch_count']} times"
        )
    finally:
        # Release the worker even when an assertion fired before the gate, then
        # take the processes this test owns down in dependency order: worker,
        # guardian, collector.  Every kill is identity-checked, so a reused pid
        # that no longer belongs to this job is never signalled.
        try:
            gate.write_text("release", encoding="utf-8")
        except OSError:
            pass
        if supervisor is not None:
            _stop_supervisor(supervisor, client)
        worker_owned: tuple[int | None, str | None] = (None, None)
        if job_id is not None:
            exec_record = evidence.read_record(
                evidence.record_path(state_dir, job_id, evidence.EXEC),
                kind=evidence.EXEC,
            )
            if exec_record.ok:
                worker = (exec_record.payload or {}).get("worker") or {}
                worker_owned = (worker.get("pid"), worker.get("start_token"))
        for pid, token in (worker_owned, guardian_owned, collector_owned):
            _kill_identity(pid, token)
        shutil.rmtree(state_dir, ignore_errors=True)
