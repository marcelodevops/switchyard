"""Regression tests for P1.6c.4b: the standalone production execution guardian.

Every test here spawns real guardian processes and real workers.  The wait
statuses, the signals and the launcher death are real; nothing is mocked,
because the whole point of the guardian is that only a real ``waitpid`` can
report how a worker ended.
"""
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import time

import pytest

from switchyard.supervisor import execution_evidence as ev
from switchyard.supervisor import guardian

JOB = "job-1"
TAG = "tag-1"
GENERATION = "gen-1"
SRC = Path(guardian.__file__).resolve().parents[2]

#: A launcher process, so a test can kill the thing that started the guardian.
#: ``hold`` makes it start a guardian and then wait to die, which is what proves
#: the job's evidence does not depend on the launcher staying alive.
LAUNCHER = """\
import json
import os
from pathlib import Path
import sys
import time

from switchyard.supervisor import guardian

spec = json.loads(sys.argv[1])
config = guardian.Config(
    state_dir=Path(spec["state_dir"]),
    job_id=spec["job_id"],
    launch_tag=spec["launch_tag"],
    launch_generation=spec["launch_generation"],
    worker_log=Path(spec["worker_log"]),
    worker_argv=tuple(spec["worker_argv"]),
)
number = spec.get("preexec_signal")
preexec = (lambda: os.kill(os.getpid(), number)) if number else None
if spec.get("hold"):
    process = guardian.spawn(config)
    print(process.pid, flush=True)
    time.sleep(120)
    raise SystemExit(0)
raise SystemExit(guardian.run(config, preexec=preexec))
"""


def _expectation(state_dir: Path, argv: list[str], *, job_id: str = JOB) -> dict:
    return ev.write_expectation(
        state_dir, job_id=job_id, launch_tag=TAG,
        launch_generation=GENERATION, worker_argv=argv,
    )


def _config(
    state_dir: Path,
    argv: list[str],
    *,
    job_id: str = JOB,
    tag: str = TAG,
    generation: str = GENERATION,
    worker_log: Path | None = None,
) -> guardian.Config:
    return guardian.Config(
        state_dir=state_dir,
        job_id=job_id,
        launch_tag=tag,
        launch_generation=generation,
        worker_log=worker_log or state_dir / "logs" / f"{job_id}.log",
        worker_argv=tuple(argv),
    )


def _worker(source: str) -> list[str]:
    return [sys.executable, "-c", source]


def _run(tmp_path: Path, spec: dict) -> subprocess.CompletedProcess:
    """Run one launcher (one guardian) and wait for it."""
    script = tmp_path / "launcher.py"
    script.write_text(LAUNCHER, encoding="utf-8")
    return subprocess.run(
        [sys.executable, str(script), json.dumps(spec)],
        cwd=str(tmp_path),
        env={**os.environ, "PYTHONPATH": str(SRC)},
        capture_output=True, text=True, timeout=60,
    )


def _start(tmp_path: Path, spec: dict) -> subprocess.Popen:
    """Start one launcher (one guardian) without waiting for it."""
    script = tmp_path / "launcher.py"
    script.write_text(LAUNCHER, encoding="utf-8")
    return subprocess.Popen(
        [sys.executable, str(script), json.dumps(spec)],
        cwd=str(tmp_path),
        env={**os.environ, "PYTHONPATH": str(SRC)},
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
    )


def _hold(tmp_path: Path, spec: dict) -> subprocess.Popen:
    """Start a launcher that spawns a guardian and then waits to be killed."""
    script = tmp_path / "launcher.py"
    script.write_text(LAUNCHER, encoding="utf-8")
    return subprocess.Popen(
        [sys.executable, str(script), json.dumps({**spec, "hold": True})],
        cwd=str(tmp_path),
        env={**os.environ, "PYTHONPATH": str(SRC)},
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
    )


def _spec(config: guardian.Config, **extra) -> dict:
    return {
        "state_dir": str(config.state_dir),
        "job_id": config.job_id,
        "launch_tag": config.launch_tag,
        "launch_generation": config.launch_generation,
        "worker_log": str(config.worker_log),
        "worker_argv": list(config.worker_argv),
        **extra,
    }


def _wait_for(predicate, *, timeout: float = 20.0, message: str = "condition"):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        value = predicate()
        if value:
            return value
        time.sleep(0.01)
    raise AssertionError(f"timed out waiting for {message}")


def _wait_resolved(state_dir: Path, *, job_id: str = JOB) -> ev.Evidence:
    def resolved():
        evidence = ev.inspect(state_dir, job_id)
        return evidence if evidence.resolved else None

    return _wait_for(resolved, message="a terminal outcome")


def test_confirmed_execution_and_normal_exit_are_recorded(tmp_path: Path) -> None:
    state_dir = tmp_path / "state"
    argv = _worker("print('hello from the worker')")
    _expectation(state_dir, argv)
    config = _config(state_dir, argv)

    completed = _run(tmp_path, _spec(config))

    assert completed.returncode == guardian.EXIT_RECORDED, completed.stderr
    evidence = ev.inspect(state_dir, JOB)
    assert evidence.outcome == ev.SUCCEEDED
    assert evidence.resolved is True
    assert evidence.execution_confirmed is True
    assert evidence.execve == ev.EXECVE_CONFIRMED
    # Confirmation always names its witness; a closed pipe alone is not one.
    assert evidence.basis == ev.BASIS_CHILD_EXIT
    assert evidence.termination == {"outcome": "exited", "exit_code": 0}
    for kind in (ev.LAUNCH, ev.EXEC, ev.EXIT):
        assert evidence.record(kind).ok, evidence.to_dict()
    assert evidence.record(ev.REFUSAL).state == ev.MISSING
    assert config.worker_log.read_text(encoding="utf-8").strip() == "hello from the worker"

    launch = evidence.record(ev.LAUNCH).payload
    exec_record = evidence.record(ev.EXEC).payload
    exit_record = evidence.record(ev.EXIT).payload
    # The guardian and the worker are distinct processes with distinct evidence.
    assert launch["guardian"]["pid"] != exec_record["worker"]["pid"]
    assert exec_record["worker"] == exit_record["worker"]
    assert launch["worker_argv_sha256"] == ev.argv_digest(argv)
    assert exit_record["worker_log_bytes"] > 0
    assert exit_record["killed_by_guardian"] is False
    # The raw witness is preserved beside its decoding.
    assert os.WIFEXITED(exit_record["wait_status"])
    assert os.WEXITSTATUS(exit_record["wait_status"]) == 0


def test_a_running_worker_is_incomplete_until_its_wait_status_arrives(
    tmp_path: Path,
) -> None:
    """No status yet is not a witness: EOF alone must not confirm execution."""
    state_dir = tmp_path / "state"
    started = tmp_path / "started.marker"
    release = tmp_path / "release.marker"
    argv = _worker(
        "import os, time\n"
        f"open({str(started)!r}, 'w').close()\n"
        f"while not os.path.exists({str(release)!r}):\n"
        "    time.sleep(0.01)\n"
    )
    _expectation(state_dir, argv)

    process = _start(tmp_path, _spec(_config(state_dir, argv)))
    try:
        _wait_for(started.exists, message="the worker to start")
        running = ev.inspect(state_dir, JOB)
        assert running.record(ev.LAUNCH).ok
        # The child is alive and its exec pipe long closed, but that proves
        # nothing: the record is not published and the job is still open.
        assert running.record(ev.EXEC).state == ev.MISSING
        assert running.outcome == ev.INCOMPLETE
        assert running.resolved is False
        release.write_bytes(b"")
        assert process.wait(timeout=30) == guardian.EXIT_RECORDED
    finally:
        if process.poll() is None:  # pragma: no cover - defensive
            process.kill()
            process.wait(timeout=10)
        process.stdout.close()
        process.stderr.close()

    evidence = ev.inspect(state_dir, JOB)
    assert evidence.outcome == ev.SUCCEEDED
    assert evidence.execution_confirmed is True
    assert evidence.basis == ev.BASIS_CHILD_EXIT
    assert evidence.termination == {"outcome": "exited", "exit_code": 0}


def test_nonzero_exit_is_a_failure_not_a_completion(tmp_path: Path) -> None:
    state_dir = tmp_path / "state"
    argv = _worker("import sys; sys.exit(7)")
    _expectation(state_dir, argv)

    completed = _run(tmp_path, _spec(_config(state_dir, argv)))

    assert completed.returncode == guardian.EXIT_RECORDED, completed.stderr
    evidence = ev.inspect(state_dir, JOB)
    assert evidence.outcome == ev.FAILED
    assert evidence.outcome != ev.SUCCEEDED
    assert evidence.termination == {"outcome": "exited", "exit_code": 7}
    assert "exit" in evidence.detail and "7" in evidence.detail


def test_signal_termination_stays_unknown_without_a_positive_witness(
    tmp_path: Path,
) -> None:
    state_dir = tmp_path / "state"
    marker = tmp_path / "ran.marker"
    # The worker really ran and then killed itself.  Its death is nevertheless
    # indistinguishable from a child that died before ``execve``, so the exit
    # status is preserved and the job stays unknown - never a success.
    argv = _worker(
        f"open({str(marker)!r}, 'w').close()\n"
        "import os, signal\n"
        "os.kill(os.getpid(), signal.SIGTERM)\n"
    )
    _expectation(state_dir, argv)

    completed = _run(tmp_path, _spec(_config(state_dir, argv)))

    assert completed.returncode == guardian.EXIT_RECORDED, completed.stderr
    assert marker.exists(), "the worker command did run"
    evidence = ev.inspect(state_dir, JOB)
    assert evidence.execve == ev.EXECVE_AMBIGUOUS
    assert evidence.basis == ev.BASIS_CHILD_SIGNALLED
    assert evidence.execution_confirmed is False
    assert evidence.outcome == ev.UNKNOWN
    assert evidence.resolved is False
    assert evidence.termination["outcome"] == "signalled"
    assert evidence.termination["signal"] == signal.SIGTERM
    assert "exit_code" not in evidence.termination
    payload = evidence.record(ev.EXIT).payload
    assert payload["killed_by_guardian"] is False
    assert os.WIFSIGNALED(payload["wait_status"])
    assert os.WTERMSIG(payload["wait_status"]) == signal.SIGTERM


def test_pre_exec_death_keeps_the_signal_but_confirms_nothing(tmp_path: Path) -> None:
    """A child killed between fork and execve must not be reported as executed."""
    state_dir = tmp_path / "state"
    marker = tmp_path / "ran.marker"
    argv = _worker(f"open({str(marker)!r}, 'w').close()")
    _expectation(state_dir, argv)
    config = _config(state_dir, argv)

    completed = _run(tmp_path, _spec(config, preexec_signal=signal.SIGKILL))

    assert completed.returncode == guardian.EXIT_RECORDED, completed.stderr
    evidence = ev.inspect(state_dir, JOB)
    # The termination was witnessed, so it is preserved...
    assert evidence.record(ev.EXIT).ok, evidence.to_dict()
    assert evidence.termination == {
        "outcome": "signalled", "signal": signal.SIGKILL, "core_dumped": False,
    }
    # ...but nothing proved the worker image was entered, so the job is unknown.
    assert evidence.execve == ev.EXECVE_AMBIGUOUS
    assert evidence.basis == ev.BASIS_CHILD_SIGNALLED
    assert evidence.execution_confirmed is False
    assert evidence.outcome == ev.UNKNOWN
    assert evidence.resolved is False
    assert "preserved" in evidence.detail
    # The worker command never ran, and its output file proves nothing.
    assert not marker.exists()
    assert config.worker_log.read_bytes() == b""


def test_launcher_death_does_not_lose_the_exit_status(tmp_path: Path) -> None:
    state_dir = tmp_path / "state"
    argv = _worker(
        "import sys, time\n"
        "print('started', flush=True)\n"
        "time.sleep(0.5)\n"
        "print('done', flush=True)\n"
        "sys.exit(0)\n"
    )
    _expectation(state_dir, argv)
    config = _config(state_dir, argv)
    launcher = _hold(tmp_path, _spec(config))
    try:
        guardian_pid = int(launcher.stdout.readline().strip())
        assert guardian_pid > 0
        _wait_for(
            lambda: config.worker_log.exists()
            and "started" in config.worker_log.read_text(encoding="utf-8"),
            message="the worker to start writing",
        )
        # The process that launched the guardian disappears; neither the
        # guardian nor the worker is its child, so both keep going.
        launcher.kill()
        assert launcher.wait(timeout=10) == -signal.SIGKILL
        _wait_for(
            lambda: ev.inspect(state_dir, JOB).record(ev.EXIT).ok,
            message="the exit record after the launcher died",
        )
    finally:
        if launcher.poll() is None:  # pragma: no cover - defensive
            launcher.kill()
            launcher.wait(timeout=10)
        if launcher.stderr is not None:
            launcher.stderr.close()
        launcher.stdout.close()

    output = config.worker_log.read_text(encoding="utf-8")
    assert "done" in output, "the worker did not survive its launcher"
    evidence = ev.inspect(state_dir, JOB)
    assert evidence.outcome == ev.SUCCEEDED
    assert evidence.execution_confirmed is True
    assert evidence.termination == {"outcome": "exited", "exit_code": 0}
    assert evidence.record(ev.EXIT).payload["worker_log_bytes"] == len(output)


def test_exec_refusal_is_durable_and_the_worker_never_runs(tmp_path: Path) -> None:
    state_dir = tmp_path / "state"
    argv = [str(tmp_path / "no-such-worker"), "--flag"]
    _expectation(state_dir, argv)
    config = _config(state_dir, argv)

    completed = _run(tmp_path, _spec(config))

    assert completed.returncode == guardian.EXIT_EXEC_REFUSED, completed.stderr
    evidence = ev.inspect(state_dir, JOB)
    assert evidence.outcome == ev.EXEC_REFUSED
    assert evidence.execve == ev.EXECVE_REFUSED
    assert evidence.basis == ev.BASIS_ERRNO_REPORTED
    assert evidence.execution_confirmed is False
    payload = evidence.record(ev.EXEC).payload
    assert payload["errno"] == 2  # ENOENT
    assert payload["errno_name"] == "ENOENT"
    # A reaped launcher child is not the job's termination: no exit record.
    assert evidence.record(ev.EXIT).state == ev.MISSING
    assert config.worker_log.read_bytes() == b""


def test_a_launch_that_disagrees_with_the_expectation_is_refused(tmp_path: Path) -> None:
    state_dir = tmp_path / "state"
    marker = tmp_path / "ran.marker"
    _expectation(state_dir, _worker("print('expected')"))
    argv = _worker(f"open({str(marker)!r}, 'w').close()")

    completed = _run(tmp_path, _spec(_config(state_dir, argv)))

    assert completed.returncode == guardian.EXIT_REFUSED, completed.stderr
    evidence = ev.inspect(state_dir, JOB)
    assert evidence.outcome == ev.REFUSED
    assert evidence.record(ev.REFUSAL).ok
    assert "worker command" in evidence.record(ev.REFUSAL).payload["reason"]
    assert evidence.record(ev.LAUNCH).state == ev.MISSING
    assert not marker.exists()
    assert completed.stderr.count("guardian refused") == 1


def test_a_launch_is_never_replayed(tmp_path: Path) -> None:
    state_dir = tmp_path / "state"
    argv = _worker("print('once')")
    _expectation(state_dir, argv)
    config = _config(state_dir, argv)

    first = _run(tmp_path, _spec(config))
    second = _run(tmp_path, _spec(config))

    assert first.returncode == guardian.EXIT_RECORDED, first.stderr
    assert second.returncode == guardian.EXIT_REFUSED, second.stderr
    assert "never replayed" in second.stderr
    evidence = ev.inspect(state_dir, JOB)
    assert evidence.outcome == ev.SUCCEEDED
    # A refusal written next to a launch would contradict it, so none is written.
    assert evidence.record(ev.REFUSAL).state == ev.MISSING
    assert config.worker_log.read_text(encoding="utf-8").strip() == "once"


def test_a_missing_expectation_is_refused_before_the_worker(tmp_path: Path) -> None:
    state_dir = tmp_path / "state"
    marker = tmp_path / "ran.marker"
    argv = _worker(f"open({str(marker)!r}, 'w').close()")
    config = _config(state_dir, argv)

    completed = _run(tmp_path, _spec(config))

    assert completed.returncode == guardian.EXIT_REFUSED, completed.stderr
    assert not marker.exists()
    evidence = ev.inspect(state_dir, JOB)
    # The refusal is durable, but with no expectation there is nothing to bind
    # it to, so it cannot authorize a verdict.
    assert evidence.record(ev.REFUSAL).ok
    assert evidence.record(ev.LAUNCH).state == ev.MISSING
    assert evidence.outcome == ev.UNKNOWN


def test_undurable_launch_evidence_stops_the_worker(tmp_path: Path) -> None:
    state_dir = tmp_path / "state"
    marker = tmp_path / "ran.marker"
    argv = _worker(f"open({str(marker)!r}, 'w').close()")
    _expectation(state_dir, argv)
    config = _config(state_dir, argv)
    evidence_dir = state_dir / ev.EVIDENCE_DIRNAME
    evidence_dir.mkdir(parents=True, exist_ok=True)

    evidence_dir.chmod(0o500)
    try:
        completed = _run(tmp_path, _spec(config))
    finally:
        evidence_dir.chmod(0o700)

    assert completed.returncode == guardian.EXIT_REFUSED, completed.stderr
    assert "not durable" in completed.stderr
    assert not marker.exists()
    assert ev.inspect(state_dir, JOB).outcome == ev.INCOMPLETE


def test_invalid_job_id_and_empty_argv_are_refused(tmp_path: Path) -> None:
    state_dir = tmp_path / "state"
    _expectation(state_dir, _worker("print('hi')"))

    bad_job = _run(tmp_path, _spec(_config(state_dir, _worker("print('hi')"), job_id="../escape")))
    no_argv = _run(tmp_path, _spec(_config(state_dir, [])))

    assert bad_job.returncode == guardian.EXIT_REFUSED, bad_job.stderr
    assert "cannot name" in bad_job.stderr
    assert no_argv.returncode == guardian.EXIT_REFUSED, no_argv.stderr
    assert ev.inspect(state_dir, JOB).outcome == ev.INCOMPLETE


def test_guardian_pipe_preserves_workspace_stdin_and_exit_evidence(tmp_path):
    from switchyard.supervisor import collector
    from switchyard.supervisor.output_store import OutputStore

    workspace = tmp_path / "workspace"
    workspace.mkdir()
    argv = _worker(
        "import os, sys; "
        "print(os.getcwd(), os.environ['GUARDIAN_TEST_TAG'], sys.stdin.read().strip()); "
        "print('worker stderr', file=sys.stderr)"
    )
    _expectation(tmp_path, argv)
    config = guardian.Config(tmp_path, JOB, TAG, GENERATION, None, tuple(argv))
    output = OutputStore(tmp_path / "output")
    read_fd, write_fd = os.pipe()
    try:
        consumer = subprocess.Popen(
            collector.collector_argv(output.output_dir, JOB, 4096),
            stdin=read_fd,
        )
        try:
            process = guardian.spawn(
                config, worker_stdout=write_fd, cwd=workspace,
                stdin=subprocess.PIPE, env={**os.environ, "GUARDIAN_TEST_TAG": "bound"},
            )
        finally:
            os.close(write_fd)
            write_fd = None
    finally:
        os.close(read_fd)
        if write_fd is not None:
            os.close(write_fd)

    try:
        process.communicate(b"worker input\n", timeout=10)
        assert process.returncode == 0
        assert consumer.wait(timeout=10) == 0
        assert ev.inspect(tmp_path, JOB).outcome == "succeeded"
        chunk = output.read(JOB)
        assert chunk.finalized
        assert f"{workspace} bound worker input" in chunk.text
        assert "worker stderr" in chunk.text
    finally:
        for child in (process, consumer):
            if child.poll() is None:
                child.kill()
                child.wait(timeout=5)
